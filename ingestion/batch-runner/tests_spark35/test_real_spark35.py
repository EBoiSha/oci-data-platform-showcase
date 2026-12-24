"""Integration tests on a REAL Spark 3.5.0 / Python 3.11 (the OCI Data Flow runtime of the PROD 2.0.1 application).

Runs dist/batch_ingestion-0.2.0.py with the real PROD framework 1.0. Faked: the metadata/audit database and the
source/ADW connections (not reachable from a laptop). Parquet writes are replaced by an in-memory collect, because
Spark on Windows cannot write files without Hadoop's winutils.exe. Everything else is real Spark: SparkConf/JVM
semantics, job groups and FAIR pools per thread, and the PROD delta (MD5) and postprocess (left-anti) transformations.

Run (separate interpreter from tests/, which uses fakes):
    source <spark env>; "$PY" -m pytest tests_spark35 -q -p no:cacheprovider
"""
import hashlib
import importlib.util
import json
import pathlib
import sys
import threading
import time
import types
import zipfile

import pytest

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "prod_snapshot" / "fw" / "python" / "lib" / "python3.11" / "site-packages"))

# oracledb / oci are imported at module level by the framework but never used here (database faked)
_oracledb = types.ModuleType("oracledb")
_oracledb.Error = type("OracleError", (Exception,), {})
_oci = types.ModuleType("oci")
_oci.BaseClient = object
sys.modules.setdefault("oracledb", _oracledb)
sys.modules.setdefault("oci", _oci)

import pyspark  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

assert pyspark.__version__ == "3.5.0", pyspark.__version__
assert sys.version_info[:2] == (3, 11), sys.version

RUN_NAME = "BATCH_TEST_SPARK35"
PROCESS_DATE = "2026-10-22-10-45-00"
COMMON = {"edpspark.jdbc_user": "edpuser", "edpspark.jdbc_password": "SECRET_COMMON"}
TABLES = {   # job name -> (TABLE_ID, job-level properties) as in PROD
    "DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP_DELTA": (4469, {"edpspark.incremental_column": "ORA_ROWSCN", "edpspark.jdbc_password": "SECRET_ERP"}),
    "DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP": (4470, {}),
    "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA": (4591, {}),
    "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS": (4592, {}),
    "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS_DELTA": (4610, {"edpspark.jdbc_password": "SECRET_ERP"}),
    "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS": (4611, {}),
    "DAILY_02_B.RAW_TEST.SLOW_TABLE_DELTA": (7001, {}),        # 0.2.0: a delta that hangs (timeout test)
    "DAILY_02_B.RAW_TEST.SLOW_TABLE": (7002, {}),
    "DAILY_02_B.RAW_TEST.FULL_TABLE": (7003, {}),              # 0.2.0: no _DELTA row, one full-load step
}
SLOW = {"DAILY_02_B.RAW_TEST.SLOW_TABLE_DELTA"}
BATCH = ["DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP", "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS",
         "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS"]
# source rows per delta job (strings, as the PROD extraction casts NUMBER/DATE to VARCHAR2/TIMESTAMP)
SOURCE = {
    "DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP_DELTA": [("1", "A", "12345678901200"), ("2", None, "12345678901201")],
    "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA": [("10", "G1", None), ("11", "G2", None), ("12", "G3", None)],
    "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS_DELTA": [("81", "CTRY", None)],
    "DAILY_02_B.RAW_TEST.SLOW_TABLE_DELTA": [("1", "X", None)],
    "DAILY_02_B.RAW_TEST.FULL_TABLE": [("5", "F", None), ("6", "G", None)],
}
# rows already in RAW (by MD5 of the business columns) -> the postprocess must keep only new ones
ALREADY_IN_RAW = {"DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS": [("10", "G1"), ("11", "G2")]}


def md5_of(*values):
    return hashlib.md5("".join(v or "" for v in values).encode()).hexdigest()


def load_dist():
    spec = importlib.util.spec_from_file_location("batch_ingestion_dist", ROOT / "dist" / "batch_ingestion-0.2.0.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


DIST = load_dist()


class FakeContextService:
    def __init__(self, file_properties, spark, process_date):
        self.process_date = process_date
        self.audit = {}
        self.order = []
        self.closed = 0
        self.pool = object()
        self.lock = threading.Lock()

    def close(self):
        self.closed += 1

    def create_pool(self, min_size=1, max_size=3):
        self.pool_max = max_size

    def is_job_running(self, job_name):
        pass

    def get_target_table(self, project_id, schema_name, table_name):
        table_id, _ = TABLES[f"{project_id}.{schema_name}.{table_name}"]
        return types.SimpleNamespace(table_id=table_id, project_id=project_id, schema_name=schema_name,
                                     table_name=table_name, table_type="INGESTION")

    def get_source_tables(self, table_id, table_type):
        return {"SOURCE": types.SimpleNamespace(table_id=table_id - 1)}

    def get_job_level_properties(self, table_id):
        return next(dict(p) for tid, p in TABLES.values() if tid == table_id)

    def get_common_properties(self):
        return dict(COMMON)

    def log_job_start(self, task_run_id, table_id, table_name, start_time, run_status):
        with self.lock:
            assert task_run_id not in self.audit
            self.audit[task_run_id] = {"TABLE_NAME": table_name, "RUN_STATUS": run_status}
            self.order.append(task_run_id)

    def log_job_end(self, task_run_id, end_time, run_status, source_count, target_count, error_message, increment_value):
        with self.lock:
            self.audit[task_run_id].update(RUN_STATUS=run_status, SOURCE_COUNT=source_count, TARGET_COUNT=target_count,
                                           ERROR_MESSAGE=error_message, WATERMARK_VALUE=increment_value)


SEEN, OUT = {}, {}
LOCK = threading.Lock()


class Spark35Delta(DIST.IngestionJob):
    """PROD IngestionJob 2.0.1 with the JDBC read replaced by local rows; process_data is the PROD code."""

    def prepare_data(self):
        conf = self._spark.sparkContext.getConf()
        with LOCK:
            SEEN[self._job_name] = {"incremental_column": conf.get("edpspark.incremental_column"),
                                    "jdbc_password": conf.get("edpspark.jdbc_password"),
                                    "pool": self._spark.sparkContext.getLocalProperty("spark.scheduler.pool")}
        cols = ["ID", "NAME"] + (["ORA_ROWSCN"] if conf.get("edpspark.incremental_column") else [])
        rows = [r[:len(cols)] for r in SOURCE[self._job_name]]
        self.source_dataframe = self._spark.createDataFrame(rows, "ID string, NAME string" + (", ORA_ROWSCN string" if len(cols) == 3 else ""))
        self.md5_cols = ["ID", "NAME"]           # PROD excludes ORA_ROWSCN from the hash
        self._source_df_count = self.source_dataframe.count()
        if self._job_name in SLOW:   # a JVM job that runs for minutes unless its job group is cancelled
            self._spark.range(0, 10 ** 13, numPartitions=1).selectExpr("sum(id)").collect()   # 1 of 4 cores
        time.sleep(0.2)

    def write_data(self):
        rows = self._target_df.collect()
        with LOCK:
            OUT[self._job_name] = rows
        self._target_df_count = len(rows)
        incremental = self._spark.sparkContext.getConf().get("edpspark.incremental_column")
        if incremental and rows:
            self._increment_value = json.dumps({incremental: max(r[incremental] for r in rows)}).replace(" ", "")

    def handle_postwrite(self):
        assert self._batch.postwrite_lock.locked()


class Spark35PostProcess(DIST.IngestionJobPostProcess):
    """PROD IngestionJobPostProcess 1.0.0 with the parquet reads replaced; process_data (left-anti on MD5) is PROD code."""

    def prepare_data(self):
        delta_rows = OUT[self._job_name + "_DELTA"]
        self.delta_dataframe = self._spark.createDataFrame(delta_rows)
        self._source_df_count = self.delta_dataframe.count()
        existing = ALREADY_IN_RAW.get(self._job_name)
        if existing:
            self.main_dataframe = self._spark.createDataFrame(
                [(a, b, md5_of(a, b)) for a, b in existing], "ID string, NAME string, EDP_ROW_HASH string")
        else:   # PROD fallback when RAW has no files yet (AnalysisException branch), executed on Spark 3.5
            from pyspark.sql.types import StructType
            from pyspark.sql import functions as F
            self.main_dataframe = self._spark.createDataFrame([], StructType([])).withColumn("EDP_ROW_HASH", F.lit(None).cast("string"))

    def write_data(self):
        rows = self._target_df.collect()
        with LOCK:
            OUT[self._job_name] = rows
        self._target_df_count = len(rows)

    def handle_postwrite(self):
        assert self._batch.postwrite_lock.locked()


DeltaJob = type("DeltaJob", (DIST.BatchJobMixin, Spark35Delta), {})
PostJob = type("PostJob", (DIST.BatchJobMixin, Spark35PostProcess), {})


@pytest.fixture
def runner(tmp_path, monkeypatch, request):
    SEEN.clear()
    OUT.clear()
    threads, mode = request.param
    props = tmp_path / "edp-default-properties.json"
    props.write_text(json.dumps({"adw.user": "ETLUSER"}))
    spark = (SparkSession.builder.master("local[4]")
             .config("spark.ui.enabled", "false")
             .config("spark.scheduler.mode", mode)
             .config("spark.kubernetes.driverEnv.DATAFLOW_RUN_NAME", RUN_NAME)
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    # In Data Flow the file arrives through spark.files; addFile needs winutils.exe on Windows, so resolve it directly
    monkeypatch.setattr(DIST.SparkFiles, "get", staticmethod(lambda name: str(props)))
    monkeypatch.setattr(DIST, "ContextPropertiesService", FakeContextService)
    r = DIST.BatchRunner(BATCH, PROCESS_DATE, "edp-default-properties.json", DeltaJob, PostJob, threads)
    r.start()   # same call path as in Data Flow: getOrCreate() returns the platform-created session
    yield r
    if r.spark.sparkContext._jsc is not None:     # PySpark sets _jsc to None once the context is stopped
        r.stop()


@pytest.mark.parametrize("runner", [(1, "FIFO")], indirect=True)
def test_sequential_batch_on_spark35(runner):
    results = runner.run()
    sc = runner.spark.sparkContext
    assert [r["status"] for r in results] == ["SUCCESS"] * 3
    # settings isolation with the real JVM SparkConf
    assert SEEN["DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP_DELTA"]["incremental_column"] == "ORA_ROWSCN"
    assert SEEN["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"] == {**SEEN["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"], "incremental_column": None, "jdbc_password": "SECRET_COMMON"}
    assert SEEN["DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS_DELTA"]["incremental_column"] is None
    assert not [k for k, _ in sc.getConf().getAll() if k.startswith("edpspark.")]
    # PROD delta transformation on Spark 3.5: MD5 = md5(concat(coalesce(col,''))) and audit columns
    xx = OUT["DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP_DELTA"]
    assert {r["EDP_ROW_HASH"] for r in xx} == {md5_of("1", "A"), md5_of("2", None)}
    assert {r["EDP_ETL_JOB_NAME"] for r in xx} == {f"{RUN_NAME}:4469"}
    assert {r["EDP_ETL_JOB_TIME"] for r in xx} == {"2026-10-22 10:45:00"}
    # PROD postprocess on Spark 3.5: only rows not yet in RAW
    assert sorted(r["ID"] for r in OUT["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS"]) == ["12"]
    assert len(OUT["DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS"]) == 1      # empty-RAW fallback branch
    audit = runner.context_service.audit
    assert audit[f"{RUN_NAME}:4469"]["WATERMARK_VALUE"] == '{"ORA_ROWSCN":"12345678901201"}'
    assert audit[f"{RUN_NAME}:4592"]["SOURCE_COUNT"] == 3 and audit[f"{RUN_NAME}:4592"]["TARGET_COUNT"] == 1
    assert all(a["RUN_STATUS"] == "SUCCESS" for a in audit.values()) and len(audit) == 6
    # Spark jobs were tagged with each table's job group
    for job in BATCH:
        assert list(sc.statusTracker().getJobIdsForGroup(job)), job
    runner.stop()
    assert runner.spark.sparkContext._jsc is None              # session stopped once, at the end


@pytest.mark.parametrize("runner", [(3, "FAIR")], indirect=True)
def test_threaded_fair_batch_on_spark35(runner):
    results = runner.run()
    sc = runner.spark.sparkContext
    assert [r["status"] for r in results] == ["SUCCESS"] * 3
    assert SEEN["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"]["incremental_column"] is None
    assert SEEN["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"]["jdbc_password"] == "SECRET_COMMON"
    assert SEEN["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS_DELTA"]["pool"] == "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS"
    seq = sc._jsc.sc().getAllPools()                       # Scala Seq[Schedulable]
    pools = {seq.apply(i).name() for i in range(seq.size())}
    assert set(BATCH) <= pools, pools          # FAIR scheduler pools created per table (spark.scheduler.pool)
    for job in BATCH:
        assert list(sc.statusTracker().getJobIdsForGroup(job)), job
    assert runner.context_service.pool_max == 4
    assert len(runner.context_service.audit) == 6


@pytest.mark.parametrize("runner", [(1, "FIFO")], indirect=True)
def test_shared_conf_leak_is_real_on_spark35(runner):
    """Why the per-table view is needed: on Spark 3.5, SparkContext._conf.set (what build_context_storage does today)
    is visible to every later getConf() in the same application."""
    sc = runner.spark.sparkContext
    sc._conf.set("edpspark.incremental_column", "ORA_ROWSCN")
    assert sc.getConf().get("edpspark.incremental_column") == "ORA_ROWSCN"
    view = runner.new_job_spark_view()
    assert view.sparkContext.getConf().get("edpspark.incremental_column") == "ORA_ROWSCN"   # copy taken after the leak
    with pytest.raises(DIST.BatchIsolationError):
        runner._check_isolation("probe")


@pytest.mark.parametrize("runner", [(1, "FIFO")], indirect=True)
def test_run_configuration_parses_on_spark35(runner):
    """The run-level settings the tool submits are valid Spark 3.5 settings with the intended values."""
    import run_conf as scripts_conf
    jconf = runner.spark.sparkContext._jvm.org.apache.spark.SparkConf(False)
    for k, v in scripts_conf.RUN_CONF.items():
        jconf.set(k, v)
    jconf.set("spark.scheduler.mode", "FAIR")
    assert jconf.getBoolean("spark.dynamicAllocation.enabled", False)
    assert jconf.getBoolean("spark.dynamicAllocation.shuffleTracking.enabled", False)
    assert jconf.getInt("spark.dynamicAllocation.minExecutors", -1) == 1
    assert jconf.getInt("spark.dynamicAllocation.maxExecutors", -1) == 5
    assert jconf.getTimeAsSeconds("spark.dynamicAllocation.executorIdleTimeout") == 60
    assert jconf.getTimeAsSeconds("spark.dynamicAllocation.schedulerBacklogTimeout") == 60
    assert jconf.getTimeAsSeconds("spark.dynamicAllocation.sustainedSchedulerBacklogTimeout") == 420
    sched = runner.spark.sparkContext._jvm.org.apache.spark.scheduler.SchedulingMode.withName(jconf.get("spark.scheduler.mode"))
    assert sched.toString() == "FAIR"


def test_settings_are_defined_in_spark35_jars():
    """Every Apache Spark key we set is a configuration entry compiled into the Spark 3.5.0 jars."""
    import os
    import run_conf as scripts_conf
    jars = pathlib.Path(os.environ["SPARK_HOME"]) / "jars"
    blobs = b""
    for jar in ("spark-core_2.12-3.5.0.jar", "spark-catalyst_2.12-3.5.0.jar"):    # spark.sql.* entries: SQLConf
        archive = zipfile.ZipFile(jars / jar)
        blobs += b"".join(archive.read(n) for n in archive.namelist() if n.endswith(".class"))
    keys = [k for k in list(scripts_conf.RUN_CONF) + list(scripts_conf.THREADED_CONF)
            + list(scripts_conf.NIGHTLY_PARITY_CONF)
            + list(scripts_conf.EXECUTOR_KEEPALIVE_CONF) + ["spark.scheduler.pool"] if not k.startswith("spark.dataflow.")]
    assert "spark.sql.parquet.datetimeRebaseModeInWrite" in keys
    missing = [k for k in keys if k.encode() not in blobs]
    assert not missing, missing


def _runner(tmp_path, monkeypatch, tables, threads, **kwargs):
    SEEN.clear()
    OUT.clear()
    props = tmp_path / "edp-default-properties.json"
    props.write_text(json.dumps({"adw.user": "ETLUSER"}))
    SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config(
        "spark.scheduler.mode", "FAIR").config("spark.kubernetes.driverEnv.DATAFLOW_RUN_NAME", RUN_NAME).config(
        "spark.sql.shuffle.partitions", "4").getOrCreate()
    monkeypatch.setattr(DIST.SparkFiles, "get", staticmethod(lambda name: str(props)))
    monkeypatch.setattr(DIST, "ContextPropertiesService", FakeContextService)
    r = DIST.BatchRunner(None, PROCESS_DATE, "edp-default-properties.json", DeltaJob, PostJob, threads, **kwargs)
    monkeypatch.setattr(DIST.BatchRunner, "_plan_project", lambda self: list(tables))
    return r


def test_table_timeout_cancels_a_real_spark_job(tmp_path, monkeypatch):
    """0.2.0 watchdog on Spark 3.5: cancelJobGroup from another thread stops the table's running JVM job; the delta is
    audited ERROR (no RUNNING row), its postprocess is not started, the other table finishes."""
    monkeypatch.setattr(DIST.BatchRunner, "WATCHDOG_INTERVAL_SECONDS", 0.2)
    monkeypatch.setattr(DIST.BatchRunner, "SECONDS_PER_MINUTE", 30)         # --table-timeout-minutes 1 -> 30 s
    T = DIST.BatchTable
    tables = [T("DAILY_02_B.RAW_TEST.SLOW_TABLE", 7002, True, 5.0),
              T("DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS", 4592, True, 1.0)]
    r = _runner(tmp_path, monkeypatch, tables, 2, project_id="DAILY_02_B", table_timeout_minutes=1)
    r.start()
    started = time.time()
    try:
        results = r.run()
    finally:
        r.stop()
    elapsed = time.time() - started
    slow, other = results
    assert elapsed < 120, elapsed                                            # the 10^13-row job did not run out
    assert slow["delta"]["status"] == "ERROR" and slow["delta"]["error"].startswith("TABLE TIMEOUT")
    assert slow["postprocess"]["status"] == "SKIPPED"
    assert other["status"] == "SUCCESS"
    audit = r.context_service.audit
    assert audit[f"{RUN_NAME}:7001"]["RUN_STATUS"] == "ERROR"
    assert f"{RUN_NAME}:7002" not in audit
    assert not [a for a in audit.values() if a["RUN_STATUS"] == "RUNNING"]


def test_full_load_table_on_spark35(tmp_path, monkeypatch):
    """0.2.0: a table without a _DELTA row runs the PROD IngestionJob once with the base job name."""
    T = DIST.BatchTable
    r = _runner(tmp_path, monkeypatch, [T("DAILY_02_B.RAW_TEST.FULL_TABLE", 7003, False, 1.0)], 1,
                project_id="DAILY_02_B")
    r.start()
    try:
        results = r.run()
    finally:
        r.stop()
    assert results[0]["status"] == "SUCCESS" and "full_load" in results[0] and "delta" not in results[0]
    assert r.context_service.audit[f"{RUN_NAME}:7003"]["TABLE_NAME"] == "DAILY_02_B.RAW_TEST.FULL_TABLE"
    assert {row["EDP_ROW_HASH"] for row in OUT["DAILY_02_B.RAW_TEST.FULL_TABLE"]} == {md5_of("5", "F"), md5_of("6", "G")}
