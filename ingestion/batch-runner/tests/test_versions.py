"""0.3.0: every ingestion version in one script. Same harness as test_batch_runner.py (real framework 1.1 lifecycle,
fake Spark / metadata). Run: python -m pytest tests -q   (after python build_batch_script.py)

Why the version matters: 1.0.0 builds EDP_ROW_HASH in the Oracle SELECT, 2.x in Spark, and the postprocess keeps only
delta rows whose EDP_ROW_HASH is not stored yet (left-anti join). A table run with the other version's hash would
re-append every row, so the version is explicit, checked, and never defaulted.
"""
import hashlib
import json
import sys
import types

import pytest

import fakes
import test_batch_runner as base
from test_batch_runner import PROCESS_DATE, RUN_NAME, TABLES, env, run  # noqa: F401  (fixture)
from test_project_mode import PROJECT, FakeCatalog, proj, run_project  # noqa: F401  (fixture)

VERSIONS = ("1.0.0", "2.0.0", "2.0.1", "2.1.0")
PROD_SHA = {   # sha256 of the job sources (prod_snapshot/v1/manifest.json)
    "ingestion_job-1.0.0.py": "2e7bbc7f0560a9e4f7a2eab6c6bc3b644c89de83087f360b57a6ac6e7ab90e5f",
    "ingestion_job-2.0.0.py": "0db734426e351782810e73116097a5ecef84d36a9327459192cb790c69784c4d",
    "ingestion_job-2.0.1.py": "71ead92e3f8f814af2afbc5b8daacf22bac15ba86df29ed5eb72c83718e05a23",
    "ingestion_job-2.1.0.py": "d34c3b78b5784b74c1d58f4d7a2c89d4b82a2bc6bfaed751849e60ec7a1422d3",
    "ingestion_job_postprocess-1.0.0.py": "485f302a2832353505f18d3c6100b6cdca6da3add4f3b0fc1bf6074490df268d",
}


# ---- embedded sources and loaders ----------------------------------------------------------------------------
def test_embedded_sources_are_the_prod_objects(env):  # noqa: F811
    sources = {**{s.name: s for s in env.dist.INGESTION_SOURCES.values()},
               env.dist.POSTPROCESS_SOURCE.name: env.dist.POSTPROCESS_SOURCE}
    assert set(sources) == set(PROD_SHA)
    objects = base.ROOT / "prod_snapshot" / "v1" / "objects"
    for name, source in sources.items():
        raw = (objects / f"jobs__{name.removesuffix('.py')}__{name}").read_bytes()
        assert source.prod_sha256 == PROD_SHA[name] == hashlib.sha256(raw).hexdigest()
        assert source.text == raw.decode("utf-8").replace("\r\n", "\n")
        assert source.sha256 == hashlib.sha256(source.text.encode("utf-8")).hexdigest()
    assert {v: s.name for v, s in env.dist.INGESTION_SOURCES.items()} == {v: f"ingestion_job-{v}.py" for v in VERSIONS}


def test_each_version_loads_into_its_own_namespace(env):  # noqa: F811
    classes = {v: env.dist.DELTA_JOB_LOADERS[v]() for v in VERSIONS}
    jobs = {v: c.__mro__[2] for v, c in classes.items()}          # Batch_* -> BatchJobMixin -> IngestionJob
    for v, cls in classes.items():
        assert cls.__mro__[1] is env.dist.BatchJobMixin
        assert jobs[v].__name__ == "IngestionJob"
        assert jobs[v].__module__ == "edp_embedded_ingestion_job_" + v.replace(".", "_")
        assert jobs[v].__module__ not in sys.modules               # dynamic module: Spark pickles closures by value
    assert len({id(j) for j in jobs.values()}) == 4                # four distinct classes
    # no shared globals: only 2.1.0 imported pandas / office365
    assert "pd" in jobs["2.1.0"].prepare_data.__globals__
    assert "pd" not in jobs["1.0.0"].prepare_data.__globals__
    assert "SharePointList" not in jobs["2.0.1"].prepare_data.__globals__
    post = env.dist.POSTPROCESS_JOB_LOADER()
    assert post.__mro__[2].__name__ == "IngestionJobPostProcess" and post.__mro__[1] is env.dist.BatchJobMixin


def test_a_changed_source_is_refused(env):  # noqa: F811
    good = env.dist.INGESTION_SOURCES["1.0.0"]
    bad = env.dist.EmbeddedSource(good.name, good.sha256, good.prod_sha256, good.text.replace("'MD5'", "'SHA1'"))
    with pytest.raises(env.dist.BatchVersionError, match="sha256"):
        env.dist.load_embedded(bad, "IngestionJob")


# ---- version resolution --------------------------------------------------------------------------------------
JOB = "DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS"


def recording_loaders(env, allowed):  # noqa: F811
    loaded = []

    def loader(version):
        def load():
            if version not in allowed:
                raise AssertionError(f"version {version} must not be loaded")
            loaded.append(version)
            return env.delta
        return load
    return {v: loader(v) for v in VERSIONS}, loaded


def run_jobs(env, version, loaders):  # noqa: F811
    argv = ["--jobs", JOB, "--process-date", PROCESS_DATE, "--ingestion-version", version]
    return env.dist.run_batch(argv, delta_job_loaders=loaders, postprocess_job_loader=env.post_loader)


def test_only_the_selected_version_is_loaded(env):  # noqa: F811
    loaders, loaded = recording_loaders(env, {"2.0.1"})
    run_jobs(env, "2.0.1", loaders)
    assert loaded == ["2.0.1"]


def test_jobs_without_cfg_row_use_the_given_version(env, capsys):  # noqa: F811
    loaders, loaded = recording_loaders(env, {"1.0.0"})
    run_jobs(env, "1.0.0", loaders)
    out = capsys.readouterr().out
    summary = json.loads(next(l for l in out.splitlines() if l.startswith("BATCH_SUMMARY ")).split(" ", 1)[1])
    assert loaded == ["1.0.0"] and summary["ingestion_version"] == "1.0.0"


def test_jobs_version_must_equal_the_cfg_value(env):  # noqa: F811
    base.CFG["DAILY_02_B"] = "1.0.0"
    loaders, loaded = recording_loaders(env, set())
    with pytest.raises(env.dist.BatchVersionError, match="CONTRADICTS"):
        run_jobs(env, "2.0.1", loaders)
    assert loaded == [] and env.services[0].audit == {}             # nothing started
    assert fakes.SparkSession._instance.stopped == 1 and env.services[0].closed == 1


def test_cfg_read_error_fails_the_run(env, monkeypatch):  # noqa: F811
    def broken(self, project_id):
        raise RuntimeError("ORA-00904: INGESTION_VERSION: invalid identifier")
    monkeypatch.setattr(base.FakeVersionCatalog, "ingestion_version", broken)
    with pytest.raises(env.dist.BatchVersionError, match="CANNOT READ"):
        run(env, [JOB])
    assert env.services[0].audit == {}


@pytest.mark.parametrize("argv", [
    ["--jobs", JOB],                                       # --jobs needs a version
    ["--jobs", JOB, "--ingestion-version", "3.0.0"],       # unknown version
    ["--project", "P", "--ingestion-version", "1.0"],
])
def test_version_argument_rules(env, argv):  # noqa: F811
    with pytest.raises(SystemExit):
        env.dist.parse_batch_arguments(argv + ["--process-date", PROCESS_DATE])


def test_project_takes_the_cfg_version(proj, capsys):  # noqa: F811
    FakeCatalog.version = "1.0.0"
    loaders, loaded = recording_loaders(proj, {"1.0.0"})
    proj.loaders = loaders
    summary, error = run_project(proj, capsys)
    assert error is None and loaded == ["1.0.0"] and summary["ingestion_version"] == "1.0.0"


@pytest.mark.parametrize("cfg,given,message", [
    (None, None, "NO INGESTION_VERSION"),                  # no default, ever
    ("2.0.1", "1.0.0", "CONTRADICTS"),
    ("9.9.9", None, "UNKNOWN INGESTION VERSION"),          # a value the check constraint would refuse
])
def test_project_version_errors_start_no_table(proj, cfg, given, message):  # noqa: F811
    FakeCatalog.version = cfg
    loaders, loaded = recording_loaders(proj, set())
    argv = ["--project", PROJECT, "--process-date", PROCESS_DATE] + (["--ingestion-version", given] if given else [])
    with pytest.raises(proj.dist.BatchVersionError, match=message):
        proj.dist.run_batch(argv, delta_job_loaders=loaders, postprocess_job_loader=proj.post_loader)
    assert loaded == [] and proj.services[0].audit == {}
    assert not [c for c in FakeCatalog.calls if c[0] == "tables"]   # failed before the plan
    assert fakes.SparkSession._instance.stopped == 1


# ---- the real PROD job code of each version, through the batch mixin ------------------------------------------
REAL_PROJECT, REAL_SCHEMA, REAL_TABLE = "DAILY_77", "RAW_TEST", "CUSTOMERS"
REAL_JOB = f"{REAL_PROJECT}.{REAL_SCHEMA}.{REAL_TABLE}"
DELTA_ID, BASE_ID, SOURCE_ID = 7701, 7702, 7700
AUDIT = [   # EDP_COLUMN_REGISTRY rows of the source = what the source dictionary returns (no DDL change)
    {"TABLE_ID": SOURCE_ID, "COLUMN_ID": 1, "COLUMN_NAME": "ID", "DATA_TYPE": "NUMBER", "DATA_LENGTH": 22,
     "DATA_PRECISION": 10, "DATA_SCALE": 0, "NULLABLE": "N"},
    {"TABLE_ID": SOURCE_ID, "COLUMN_ID": 2, "COLUMN_NAME": "NAME", "DATA_TYPE": "VARCHAR2", "DATA_LENGTH": 100,
     "DATA_PRECISION": None, "DATA_SCALE": None, "NULLABLE": "Y"},
    {"TABLE_ID": SOURCE_ID, "COLUMN_ID": 3, "COLUMN_NAME": "UPDATED", "DATA_TYPE": "DATE", "DATA_LENGTH": 7,
     "DATA_PRECISION": None, "DATA_SCALE": None, "NULLABLE": "Y"},
    {"TABLE_ID": SOURCE_ID, "COLUMN_ID": 4, "COLUMN_NAME": "NOTE", "DATA_TYPE": "CLOB", "DATA_LENGTH": 4000,
     "DATA_PRECISION": None, "DATA_SCALE": None, "NULLABLE": "Y"},
]
ORACLE = "oracle.jdbc.driver.OracleDriver"
SEEN = {}


class FakeColumn:
    def __init__(self, label, name):
        self.ref = (label, name)

    def __eq__(self, other):
        return ("==", self.ref, other.ref)


class FakeDF:
    def __init__(self, label, rows=None, columns=()):
        self.label, self.rows, self.columns = label, rows or [], list(columns)

    def collect(self):
        return [types.SimpleNamespace(asDict=lambda r=r: dict(r)) for r in self.rows]

    def count(self):
        return 5

    def withColumn(self, name, expression):
        return FakeDF(self.label, self.rows, self.columns + [(name, expression)])

    def __getitem__(self, column):
        return FakeColumn(self.label, column)

    def join(self, other, on, how):
        SEEN["join"] = {"left": self.label, "right": other.label, "on": on, "how": how}
        return FakeDF(f"{self.label} {how} {other.label}", columns=self.columns)


class FakeEdpSparkService:
    def __init__(self, spark):
        self.spark = spark

    def read_jdbc_table(self, options):
        SEEN.setdefault("jdbc", []).append(dict(options))
        if "ALL_TAB_COLUMNS" in options["dbtable"]:
            return FakeDF("dictionary", rows=AUDIT)
        return FakeDF("source")

    def read_source_table(self, context, schema, options, process_date):
        return FakeDF("delta parquet" if context.table_id == DELTA_ID else "stored parquet")


def context_service_class():
    class RealJobContextService(base.FakeContextService):
        """Adds what the real job code reads: the source context, the DDL audit and the watermark."""

        def get_source_tables(self, table_id, table_type):
            if table_id == BASE_ID:            # postprocess: reads the delta table's files
                return {"SOURCE": types.SimpleNamespace(table_id=DELTA_ID)}
            return {"SOURCE": types.SimpleNamespace(table_id=SOURCE_ID, write_format=ORACLE, host="src-host:1521",
                                                    location="SRCDB", schema_name="SRC", table_name=REAL_TABLE,
                                                    partition_name=None)}

        def get_ddl_audit(self, table_id=None, schema_name=None, table_name=None):
            return [dict(r) for r in AUDIT]

        def get_increment_value(self, table_id, columns):
            return ['{"ORA_ROWSCN": 123}']

        def execute_dml(self, query, binds):
            SEEN.setdefault("dml", []).append(query)
    return RealJobContextService


def recorded_write(self):
    SEEN.setdefault("target", {})[self._job_name] = self._target_df
    self._target_df_count = 5


def real_loaders(env):  # noqa: F811
    def wrap(loader):
        return lambda: type("Real", (loader(),), {"write_data": recorded_write, "handle_postwrite": lambda self: None})
    return {v: wrap(env.dist.DELTA_JOB_LOADERS[v]) for v in VERSIONS}, wrap(env.dist.POSTPROCESS_JOB_LOADER)


@pytest.fixture
def real(env, monkeypatch):  # noqa: F811
    SEEN.clear()
    service_class = context_service_class()

    def make_service(*a):
        env.services.append(service_class(*a))
        return env.services[-1]
    monkeypatch.setattr(env.dist, "ContextPropertiesService", make_service)
    monkeypatch.setattr(env.dist, "EdpSparkService", FakeEdpSparkService)
    monkeypatch.setitem(TABLES, f"{REAL_JOB}_DELTA", (DELTA_ID, {"edpspark.incremental_column": "ORA_ROWSCN"}))
    monkeypatch.setitem(TABLES, REAL_JOB, (BASE_ID, {}))
    env.loaders, env.post_loader = real_loaders(env)
    return env


def extraction_query():
    """The data read: has the fetch size; the count read is a copy of it that selects 1."""
    return next(o["dbtable"] for o in SEEN["jdbc"] if "fetchsize" in o and not o["dbtable"].startswith('(SELECT 1 AS'))


def spark_columns():
    return dict(SEEN["target"][f"{REAL_JOB}_DELTA"].columns)


@pytest.mark.parametrize("version", VERSIONS)
def test_real_job_runs_through_the_batch(real, version):
    run(real, [REAL_JOB], version=version)
    audit = real.services[0].audit
    assert audit[f"{RUN_NAME}:{DELTA_ID}"]["RUN_STATUS"] == "SUCCESS"
    assert audit[f"{RUN_NAME}:{DELTA_ID}"]["SOURCE_COUNT"] == 5
    assert audit[f"{RUN_NAME}:{BASE_ID}"]["RUN_STATUS"] == "SUCCESS"            # the real postprocess
    assert "ORA_ROWSCN > 123" in extraction_query()                             # watermark filter
    assert spark_columns()["EDP_ETL_JOB_NAME"] == ("lit", (f"{RUN_NAME}:{DELTA_ID}",))  # batch audit key
    assert SEEN["join"] == {"left": "delta parquet", "right": "stored parquet", "how": "left_anti",
                            "on": ("==", ("delta parquet", "EDP_ROW_HASH"), ("stored parquet", "EDP_ROW_HASH"))}
    assert "dml" not in SEEN                                                    # DDL unchanged: no audit rewrite


def test_1_0_0_builds_the_hash_in_oracle(real):
    run(real, [REAL_JOB], version="1.0.0")
    query = extraction_query()
    for column in ("ID", "NAME", "UPDATED"):
        assert f"STANDARD_HASH({column}, 'MD5')" in query
    assert "STANDARD_HASH(NOTE" not in query                                    # CLOB left out
    assert "AS EDP_ROW_HASH" in query
    assert "EDP_ROW_HASH" not in spark_columns()                                # nothing added in Spark


@pytest.mark.parametrize("version", ["2.0.0", "2.0.1", "2.1.0"])
def test_2_x_builds_the_hash_in_spark(real, version):
    run(real, [REAL_JOB], version=version)
    assert "STANDARD_HASH" not in extraction_query()
    name, (concat,) = spark_columns()["EDP_ROW_HASH"]
    assert name == "md5" and concat[0] == "concat"
    hashed = [part[1][0][1][0] for part in concat[1]]                           # coalesce(col(X), lit(''))
    assert hashed == ["ID", "NAME", "UPDATED"]                                  # CLOB and ORA_ROWSCN left out


@pytest.mark.parametrize("version,filtered", [("1.0.0", False), ("2.0.0", True), ("2.0.1", False), ("2.1.0", False)])
def test_only_2_0_0_filters_the_dictionary_on_column_id(real, version, filtered):
    run(real, [REAL_JOB], version=version)
    dictionary = next(o["dbtable"] for o in SEEN["jdbc"] if "ALL_TAB_COLUMNS" in o["dbtable"])
    assert ("COLUMN_ID IS NOT NULL" in dictionary) is filtered


@pytest.mark.parametrize("version,expected", [
    ("1.0.0", "encrypt=false;"),
    ("2.0.0", "encrypt=false;"),
    ("2.0.1", "encrypt=false;applicationIntent=ReadOnly;"),
    ("2.1.0", "encrypt=false;trustServerCertificate=true;transparentNetworkIPResolution=false;"),
])
def test_sql_server_url_stays_per_version(env, version, expected):  # noqa: F811
    job = env.dist.DELTA_JOB_LOADERS[version]()
    spark = types.SimpleNamespace(sparkContext=types.SimpleNamespace(getConf=lambda: fakes.SparkConf()))
    context = types.SimpleNamespace(write_format="com.microsoft.sqlserver.jdbc.SQLServerDriver", host="sql01",
                                    location="DB1")
    options = job.set_jdbc_properties(types.SimpleNamespace(_spark=spark), context)
    assert options["url"] == f"jdbc:sqlserver://sql01;databaseName=DB1;{expected}"
