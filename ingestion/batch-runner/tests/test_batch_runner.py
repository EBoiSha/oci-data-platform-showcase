"""Local tests of the batch runner against the real PROD framework 1.1 (EdpSpark.setup/runjob/build_context_storage),
with fake Spark/metadata. Run: python -m pytest tests -q   (after python build_batch_script.py)

Since 0.3.0 these run the 0.2.0 behaviour as ingestion version 2.0.1 (the four live groups); the per-version tests are
in test_versions.py.
"""
import importlib.util
import json
import pathlib
import sys
import threading
import time
import types

import pytest

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT / "prod_snapshot" / "fw-1.1" / "python" / "lib" / "python3.11" / "site-packages"))

import fakes  # noqa: E402

fakes.install()

from edp_data_engineering.edpspark import EdpSpark  # noqa: E402

RUN_NAME = "BATCH_TEST_RUN"
PROCESS_DATE = "2026-10-22-14-00-00"
BASE_CONF = {
    "spark.kubernetes.driverEnv.DATAFLOW_RUN_NAME": RUN_NAME,
    "spark.files": "oci://dataflow-scripts@ns/prod/resources/edp-default-properties.json",
}
COMMON = {"edpspark.jdbc_user": "edpuser", "edpspark.jdbc_password": "SECRET_COMMON"}

# job name -> (TABLE_ID, job-level properties); mirrors the real PROD rows of the first test batch
TABLES = {
    "DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP_DELTA": (4469, {"edpspark.incremental_column": "ORA_ROWSCN", "edpspark.jdbc_password": "SECRET_ERP"}),
    "DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP": (4470, {}),
    "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA": (4591, {}),
    "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS": (4592, {}),
    "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS_DELTA": (4610, {"edpspark.jdbc_password": "SECRET_ERP"}),
    "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS": (4611, {}),
    "DAILY_00_B.RAW_APP_CORE.POSSIBLE_DUPLICATES_DELTA": (4132, {"edpspark.incremental_column": "ORA_ROWSCN"}),
    "DAILY_00_B.RAW_APP_CORE.POSSIBLE_DUPLICATES": (4133, {}),
}


VERSION = "0.3.3"
INGESTION_VERSION = "2.0.1"
CFG = {}                    # PROJECT_ID -> EDP_BATCH_GROUP_CFG.INGESTION_VERSION (absent = no cfg row)


class FakeVersionCatalog:
    """BatchCatalog for --jobs runs: only the cfg version is read."""

    def __init__(self, pool):
        self.pool = pool

    def ingestion_version(self, project_id):
        return CFG.get(project_id)


def load_dist():
    path = ROOT / "dist" / f"batch_ingestion-{VERSION}.py"
    spec = importlib.util.spec_from_file_location("batch_ingestion_dist", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeContextService:
    """Stands in for ContextPropertiesService (PROD metadata + audit tables)."""

    def __init__(self, file_properties, spark, process_date):
        self.process_date = process_date
        self._process_date = process_date          # the attribute the real service resolves TRANSACTION_DATE with
        self.source_dates = []                     # (table_id, date) per get_source_tables; shared by copies
        self.audit = {}
        self.events = []
        self.closed = 0
        self.running = set()
        self.pool = object()
        self.lock = threading.Lock()

    def close(self):
        self.closed += 1

    def create_pool(self, min_size=1, max_size=3):
        self.pool_max = max_size

    def is_job_running(self, job_name):
        if job_name in self.running:
            raise Exception(f"ERROR: Job with table_name {job_name} has running instances.")

    def get_target_table(self, project_id, schema_name, table_name):
        table_id, _ = TABLES[f"{project_id}.{schema_name}.{table_name}"]
        return types.SimpleNamespace(table_id=table_id, project_id=project_id, schema_name=schema_name,
                                     table_name=table_name, table_type="INGESTION", location=f"/raw/{table_name.lower()}/")

    def get_source_tables(self, table_id, table_type):
        with self.lock:
            self.source_dates.append((table_id, self._process_date.strftime("%Y-%m-%d-%H-%M-%S")))
        return {"SOURCE": types.SimpleNamespace(table_id=table_id - 1)}

    def get_job_level_properties(self, table_id):
        return next(dict(p) for tid, p in TABLES.values() if tid == table_id)

    def get_common_properties(self):
        return dict(COMMON)

    def log_job_start(self, task_run_id, table_id, table_name, start_time, run_status):
        with self.lock:
            assert task_run_id not in self.audit, f"duplicate TASK_RUN_ID {task_run_id}"
            self.audit[task_run_id] = {"TABLE_ID": table_id, "TABLE_NAME": table_name, "RUN_STATUS": run_status}
            self.events.append(("start", task_run_id))

    def log_job_end(self, task_run_id, end_time, run_status, source_count, target_count, error_message, increment_value):
        with self.lock:
            self.audit[task_run_id].update(RUN_STATUS=run_status, SOURCE_COUNT=source_count, TARGET_COUNT=target_count,
                                           ERROR_MESSAGE=error_message, WATERMARK_VALUE=increment_value)
            self.events.append(("end", task_run_id))


class Recorder:
    def __init__(self):
        self.seen = {}
        self.hang = {}          # job name -> seconds; the step waits that long or until its job group is cancelled
        self.fail = set()
        self.write_shared_conf = set()
        self.sleep = 0.0
        self.lock = threading.Lock()


REC = Recorder()


class FakeStep(EdpSpark):
    """Replaces the data movement of IngestionJob / IngestionJobPostProcess; the lifecycle is the real EdpSpark one."""

    def prepare_data(self):
        conf = self._spark.sparkContext.getConf()
        with REC.lock:
            REC.seen[self._job_name] = {
                "incremental_column": conf.get("edpspark.incremental_column"),
                "jdbc_password": conf.get("edpspark.jdbc_password"),
                "process_date": self._process_date.strftime("%Y-%m-%d-%H-%M-%S"),
                "thread": threading.current_thread().name,
                "scheduler_pool": getattr(self._spark.sparkContext.local, "spark_scheduler_pool", None),
            }
        if REC.sleep:
            time.sleep(REC.sleep)
        if self._job_name in REC.hang:
            context = self._spark.sparkContext
            group = context.local.group
            until = time.time() + REC.hang[self._job_name]
            while time.time() < until:
                if group in context.cancel_calls:
                    raise RuntimeError(f"Job group {group} cancelled")
                time.sleep(0.01)
        if self._job_name in REC.write_shared_conf:
            self._spark.sparkContext._shared_context._conf.set("edpspark.leaked", "x")
        if self._job_name in REC.fail:
            raise ValueError("source unreachable")
        self._source_df_count = 5

    def process_data(self):
        pass

    def write_data(self):
        self._target_df_count = 5
        if self._spark.sparkContext.getConf().get("edpspark.incremental_column"):
            self._increment_value = '{"ORA_ROWSCN":"123"}'

    def handle_postwrite(self):
        assert self._batch.postwrite_lock.locked()


@pytest.fixture
def env(tmp_path, monkeypatch):
    global REC
    REC = Recorder()
    fakes.reset_session(BASE_CONF)
    props = tmp_path / "edp-default-properties.json"
    props.write_text(json.dumps({"adw.user": "ETLUSER"}))
    fakes.SparkFiles.files = {"edp-default-properties.json": str(props)}
    dist = load_dist()
    services = []

    def make_service(*a):
        services.append(FakeContextService(*a))
        return services[-1]

    monkeypatch.setattr(dist, "ContextPropertiesService", make_service)
    monkeypatch.setattr(dist, "BatchCatalog", FakeVersionCatalog)
    monkeypatch.setattr(sys.modules[__name__], "CFG", {})
    delta = type("TDelta", (dist.BatchJobMixin, FakeStep), {})
    post = type("TPost", (dist.BatchJobMixin, FakeStep), {})
    loaders = {v: (lambda: delta) for v in dist.INGESTION_VERSIONS}
    return types.SimpleNamespace(dist=dist, delta=delta, post=post, services=services, loaders=loaders,
                                 post_loader=lambda: post)


def run(env, jobs, threads=1, version=INGESTION_VERSION):
    argv = ["--jobs", ",".join(jobs), "--process-date", PROCESS_DATE, "--threads", str(threads),
            "--ingestion-version", version]
    return env.dist.run_batch(argv, delta_job_loaders=env.loaders, postprocess_job_loader=env.post_loader)


BATCH = ["DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP", "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS",
         "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS", "DAILY_00_B.RAW_APP_CORE.POSSIBLE_DUPLICATES"]


def test_settings_do_not_leak_between_tables(env):
    run(env, BATCH)
    seen = REC.seen
    assert seen["DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP_DELTA"] == {**seen["DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP_DELTA"], "incremental_column": "ORA_ROWSCN", "jdbc_password": "SECRET_ERP"}
    # CASE_GROUPS runs right after an ORA_ROWSCN + ERP-password table: must see neither
    assert seen["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"]["incremental_column"] is None
    assert seen["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"]["jdbc_password"] == "SECRET_COMMON"
    assert seen["DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS_DELTA"]["incremental_column"] is None
    assert seen["DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS_DELTA"]["jdbc_password"] == "SECRET_ERP"
    assert seen["DAILY_00_B.RAW_APP_CORE.POSSIBLE_DUPLICATES_DELTA"]["jdbc_password"] == "SECRET_COMMON"
    shared = dict(fakes.SparkSession._instance.sparkContext._conf.getAll())
    assert not [k for k in shared if k.startswith("edpspark.")]


def test_audit_rows_unique_per_table_and_step(env):
    run(env, BATCH)
    audit = env.services[0].audit
    assert len(audit) == 8
    for job, (table_id, _) in TABLES.items():
        row = audit[f"{RUN_NAME}:{table_id}"]
        assert row["TABLE_NAME"] == job and row["TABLE_ID"] == table_id and row["RUN_STATUS"] == "SUCCESS"
    assert audit[f"{RUN_NAME}:4469"]["WATERMARK_VALUE"] == '{"ORA_ROWSCN":"123"}'
    assert audit[f"{RUN_NAME}:4591"]["WATERMARK_VALUE"] is None


def test_delta_then_postprocess_same_process_date_and_order(env):
    run(env, BATCH)
    order = [e[1] for e in env.services[0].events if e[0] == "start"]
    for base in BATCH:
        d, p = TABLES[base + "_DELTA"][0], TABLES[base][0]
        assert order.index(f"{RUN_NAME}:{d}") < order.index(f"{RUN_NAME}:{p}")
    assert {s["process_date"] for s in REC.seen.values()} == {PROCESS_DATE}
    assert env.services[0].process_date.strftime("%Y-%m-%d-%H-%M-%S") == PROCESS_DATE


def test_session_and_pool_closed_once_at_end(env):
    run(env, BATCH)
    assert fakes.SparkSession._instance.stopped == 1
    assert env.services[0].closed == 1
    assert len(env.services) == 1


def test_failed_delta_skips_postprocess_and_batch_continues(env):
    REC.fail.add("DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA")
    with pytest.raises(RuntimeError, match="1 FAILED OR NOT STARTED TABLE"):
        run(env, BATCH)
    audit = env.services[0].audit
    assert audit[f"{RUN_NAME}:4591"]["RUN_STATUS"] == "ERROR"
    assert "source unreachable" in audit[f"{RUN_NAME}:4591"]["ERROR_MESSAGE"]
    assert f"{RUN_NAME}:4592" not in audit                       # postprocess not started
    assert audit[f"{RUN_NAME}:4611"]["RUN_STATUS"] == "SUCCESS"  # later tables still ran
    assert fakes.SparkSession._instance.stopped == 1


def test_running_nightly_blocks_table_without_audit_row(env):
    env_cls = env.dist.ContextPropertiesService

    def make(*a):
        svc = env_cls(*a)
        svc.running.add("DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS_DELTA")
        return svc

    env.dist.ContextPropertiesService = make
    with pytest.raises(RuntimeError):
        run(env, BATCH)
    audit = env.services[0].audit
    assert f"{RUN_NAME}:4610" not in audit and f"{RUN_NAME}:4611" not in audit
    assert audit[f"{RUN_NAME}:4133"]["RUN_STATUS"] == "SUCCESS"


def test_shared_conf_write_stops_batch(env):
    REC.write_shared_conf.add("DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA")
    with pytest.raises(env.dist.BatchIsolationError):
        run(env, BATCH)
    audit = env.services[0].audit
    assert audit[f"{RUN_NAME}:4592"]["RUN_STATUS"] == "SUCCESS"   # pair completed before stopping
    assert f"{RUN_NAME}:4610" not in audit                         # next table not started
    assert fakes.SparkSession._instance.stopped == 1


def test_threads_keep_isolation(env):
    REC.sleep = 0.05
    run(env, BATCH, threads=4)
    assert len({s["thread"] for s in REC.seen.values()}) > 1
    assert REC.seen["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"]["incremental_column"] is None
    assert REC.seen["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"]["jdbc_password"] == "SECRET_COMMON"
    assert REC.seen["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS"]["scheduler_pool"] == "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS"
    assert env.services[0].pool_max == 5
    assert len(env.services[0].audit) == 8


@pytest.mark.parametrize("jobs,date", [
    (["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"], PROCESS_DATE),
    (["RAW_APP_CORE2.CASE_GROUPS"], PROCESS_DATE),
    (["A.B.C", "A.B.C"], PROCESS_DATE),
    (["A.B.C"], "2026-10-22"),
])
def test_argument_validation(env, jobs, date):
    with pytest.raises((SystemExit, ValueError)):
        env.dist.parse_batch_arguments(["--jobs", ",".join(jobs), "--process-date", date,
                                        "--ingestion-version", INGESTION_VERSION])


def test_dist_contains_prod_sources_verbatim():
    """Every job source is in the script whole (LF line endings), the 0.2.0 ones included."""
    dist = (ROOT / "dist" / f"batch_ingestion-{VERSION}.py").read_text(encoding="utf-8")
    objects = ROOT / "prod_snapshot" / "v1" / "objects"
    names = ["ingestion_job-1.0.0.py", "ingestion_job-2.0.0.py", "ingestion_job-2.0.1.py", "ingestion_job-2.1.0.py",
             "ingestion_job_postprocess-1.0.0.py"]
    for name in names:
        text = (objects / f"jobs__{name.removesuffix('.py')}__{name}").read_bytes().decode("utf-8").replace("\r\n", "\n")
        assert f"text=r'''{text}'''" in dist, name
    for name in ("ingestion_job-2.0.1.py", "ingestion_job_postprocess-1.0.0.py"):   # the files 0.2.0 was built from
        assert (ROOT / "prod_snapshot" / name).read_bytes() == (objects / f"jobs__{name.removesuffix('.py')}__{name}").read_bytes()
