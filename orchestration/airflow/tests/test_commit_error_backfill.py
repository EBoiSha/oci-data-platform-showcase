"""Local tests of dags/edp_commit_error_backfill.py (the commit-error sensor and its backfill DAG).

Airflow does not import on Windows (os.register_at_fork), so these tests stub the few Airflow names the file uses and
test its logic: event parsing, dedup, the sensor's poke, launch / wait / report decisions, and that the SIT and PROD
copies (DAG and SQL) differ only where they must. The real DAG import test runs on the VM (phase dags).

    python -m pytest tests -q
"""
import importlib.util
import pathlib
import sys
import types
from datetime import datetime
from unittest import mock

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SIT_DAG = ROOT / "dags" / "edp_commit_error_backfill.py"
PRD_DAG = ROOT / "dags" / "edp_commit_error_backfill.py"
SIT_SQL = ROOT / "infra" / "db" / "commit_error_backfill" / "01_etluser_airflow_launch_backfill_sit.sql"
PRD_SQL = ROOT / "infra" / "prod" / "db" / "commit_error_backfill" / "01_etluser_airflow_launch_backfill_prd.sql"

NIGHTLY = "DAILY_04_C_BATCH_P2OF3_2026_11_11_03_00_13_1794355200000_11112222:6277"   # the audit format
COLON_GROUP = "DAILY_00_00_V2_BATCH_P1OF2_2026_11_15_00_00_09_1794551010001_11223344:2070"


# ---- Airflow stubs -----------------------------------------------------------------------------------------------

class _Skip(Exception):
    pass


class _Fail(Exception):
    pass


class _Poke:
    def __init__(self, is_done, xcom_value=None):
        self.is_done, self.xcom_value = is_done, xcom_value


class _Sensor:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.output = mock.MagicMock()


class _Dag:
    instances = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        _Dag.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _Op:
    def __init__(self, **kwargs):
        self.kwargs = kwargs

    def __rshift__(self, other):
        return other


class _OraError(Exception):
    pass


VARIABLES = {}


def _install_stubs():
    sdk = types.ModuleType("airflow.sdk")
    sdk.DAG, sdk.BaseSensorOperator, sdk.PokeReturnValue = _Dag, _Sensor, _Poke
    sdk.BaseHook = mock.MagicMock()
    sdk.Variable = types.SimpleNamespace(get=lambda key, default=None: VARIABLES.get(key, default))
    exc = types.ModuleType("airflow.sdk.exceptions")
    exc.AirflowSkipException, exc.AirflowFailException = _Skip, _Fail
    py_ops = types.ModuleType("airflow.providers.standard.operators.python")
    py_ops.PythonOperator = py_ops.BranchPythonOperator = _Op
    trig = types.ModuleType("airflow.providers.standard.operators.trigger_dagrun")
    trig.TriggerDagRunOperator = mock.MagicMock()
    sens = types.ModuleType("airflow.providers.standard.sensors.python")
    sens.PythonSensor = _Op
    ora = types.ModuleType("oracledb")
    ora.DatabaseError = _OraError
    pend = types.ModuleType("pendulum")     # only datetime(..., tz=) and now(tz).naive() are used
    pend.datetime = lambda *a, tz=None: datetime(*a)
    pend.now = lambda tz=None: types.SimpleNamespace(naive=lambda: datetime(2026, 11, 15, 4, 10, 0))
    sys.modules["pendulum"] = pend
    for name in ("airflow", "airflow.providers", "airflow.providers.standard", "airflow.providers.standard.operators",
                 "airflow.providers.standard.sensors"):
        sys.modules.setdefault(name, types.ModuleType(name))
    sys.modules.update({"airflow.sdk": sdk, "airflow.sdk.exceptions": exc,
                        "airflow.providers.standard.operators.python": py_ops,
                        "airflow.providers.standard.operators.trigger_dagrun": trig,
                        "airflow.providers.standard.sensors.python": sens, "oracledb": ora})


def load(path):
    _install_stubs()
    _Dag.instances = []
    spec = importlib.util.spec_from_file_location(f"dag_{path.parent.name}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def dag():
    VARIABLES.clear()
    return load(SIT_DAG)


class FakeTI:
    def __init__(self, xcoms=None, runs=()):
        self.xcoms, self.pushed, self.runs = dict(xcoms or {}), {}, set(runs)

    def xcom_pull(self, task_ids, key="return_value"):
        return self.pushed.get((task_ids, key)) if key != "return_value" else self.xcoms.get(task_ids)

    def xcom_push(self, key, value):
        self.pushed[(self.current, key)] = value

    def get_dr_count(self, dag_id, run_ids):
        return sum(1 for r in run_ids if (dag_id, r) in self.runs)


class FakeCursor:
    """callproc fills the OUT variables in order; execute/fetchone return the audit row of the attempt."""

    def __init__(self, outs=(), error=None, audit=(None, None)):
        self.outs, self.error, self.audit, self.calls = list(outs), error, audit, []

    def var(self, _type):
        return types.SimpleNamespace(value=None, getvalue=lambda self_=None: None)

    def callproc(self, name, args):
        self.calls.append((name, args))
        if self.error:
            raise self.error
        out_vars = [a for a in args if isinstance(a, types.SimpleNamespace)]
        for var, value in zip(out_vars, self.outs):
            var.getvalue = (lambda v: (lambda: v))(value)

    def execute(self, sql, **binds):
        self.calls.append(("execute", binds))

    def fetchone(self):
        return self.audit

    def fetchall(self):
        return []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeDB:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def event(dag, **over):
    e = dag.events_from_rows([(6277, "DAILY_04_C", "RAW_APP_CORE", "USAGE_STATS", NIGHTLY, "2026-11-11 03:00:13",
                               "AUTHORIZED_COMMITTER")])[0]
    return {**e, "mode": "act", **over}


# ---- pure helpers ------------------------------------------------------------------------------------------------

def test_load_dt_from_real_batch_run_names(dag):
    assert dag.load_dt_from_task_run_id(NIGHTLY) == "2026-11-11-03-00-13"
    assert dag.load_dt_from_task_run_id(COLON_GROUP) == "2026-11-15-00-00-09"       # ':' in the group -> '_' in DI
    for not_batch in ("INGESTION_POSTPROCESS__50411377", "BACKFILL_E2E_20261108T155017:6277",
                      "AUTOBF_6277_20261111030013_A1_1794_1:6277", None, ""):
        assert dag.load_dt_from_task_run_id(not_batch) is None


def test_events_one_per_table_and_night_oldest_first(dag):
    rows = [
        (6277, "DAILY_04_C", "RAW_APP_CORE", "USAGE_STATS", NIGHTLY, "2026-11-11 03:00:13", "AUTHORIZED_COMMITTER"),
        (6277, "DAILY_04_C", "RAW_APP_CORE", "USAGE_STATS", NIGHTLY, "2026-11-11 03:05:00", "RENAME"),
        (1288, "DAILY_02", "RAW_APP_CORE", "FOLLOW_UPS_DELTA", COLON_GROUP, "2026-11-15 00:01:00", "RENAME"),
        (1, "P", "S", "T", "INGESTION_POSTPROCESS__1", "2026-11-15 00:02:00", "RENAME"),     # no date: dropped
    ]
    events = dag.events_from_rows(rows)
    assert [(e["table_id"], e["load_dt"]) for e in events] == [(6277, "2026-11-11-03-00-13"), (1288, "2026-11-15-00-00-09")]
    assert events[0]["signature"] == "AUTHORIZED_COMMITTER" and not events[0]["is_delta"]
    assert events[1]["is_delta"] and events[1]["run_id"] == "cebf__1288__2026-11-15-00-00-09"
    assert dag.trigger_kwargs(events[0]) == {"trigger_run_id": "cebf__6277__2026-11-11-03-00-13", "conf": events[0]}


@pytest.mark.parametrize("di,audit,error,mode,expected", [
    ("SUCCESS", "SUCCESS", None, "BACKFILL", "SUCCESS"),
    ("SUCCESS", None, None, "BACKFILL", "SUCCESS"),                   # slice was already complete: no table ran
    ("SUCCESS", None, None, "CLEAN_ONLY", "SUCCESS"),
    ("ERROR", "ERROR", "... Authorized committer (attemptNumber=0 ...", "BACKFILL", "RETRY"),
    ("ERROR", "ERROR", "java.io.IOException: Unable to perform rename", "BACKFILL", "RETRY"),
    ("ERROR", "ERROR", "ORA-01017: invalid username/password", "BACKFILL", "FAILED"),
    ("ERROR", None, None, "BACKFILL", "FAILED"),                       # e.g. preflight or cleanup refused
    ("TERMINATED", None, None, "BACKFILL", "FAILED"),
    ("SUCCESS", "ERROR", "ORA-00001", "BACKFILL", "FAILED"),
])
def test_attempt_outcome(dag, di, audit, error, mode, expected):
    assert dag.attempt_outcome(di, audit, error, mode) == expected


def test_before_dwh_retry(dag):
    assert dag.before_dwh_retry("2026-11-15-01-00-15", datetime(2026, 11, 15, 8, 44))
    assert not dag.before_dwh_retry("2026-11-15-01-00-15", datetime(2026, 11, 15, 8, 46))
    assert dag.before_dwh_retry("2026-11-14-23-30-00", datetime(2026, 11, 15, 6, 0))    # 23:30 belongs to the 15th


def test_ora_code(dag):
    assert dag.ora_code(Exception("ORA-20913: AIRFLOW_LAUNCH_BACKFILL: x")) == 20913
    assert dag.ora_code(Exception("DPY-4011")) is None


# ---- sensor ------------------------------------------------------------------------------------------------------

def test_sensor_ignores_events_that_already_have_a_run(dag, monkeypatch):
    e1, e2 = event(dag), {**event(dag), "table_id": 1, "run_id": "cebf__1__x"}
    monkeypatch.setattr(dag, "find_events", lambda: [e1, e2])
    sensor = dag.CommitErrorSensor(task_id="s", backfill_dag_id="bf")
    ti = FakeTI(runs={("bf", e1["run_id"])})
    result = sensor.poke({"ti": ti})
    assert result.is_done and result.xcom_value == [e2]
    ti.runs.add(("bf", e2["run_id"]))
    result = sensor.poke({"ti": ti})
    assert not result.is_done and result.xcom_value == []          # nothing new: reschedule, no tight loop


def test_dags_are_wired_as_designed(dag):
    watch, backfill = _Dag.instances
    assert watch.kwargs["dag_id"] == "edp_commit_error_watch" and watch.kwargs["schedule"] is None   # SIT: manual
    assert watch.kwargs["max_active_runs"] == 1
    assert backfill.kwargs["schedule"] is None and backfill.kwargs["max_active_runs"] == 2
    assert backfill.kwargs["default_args"]["retries"] == 0
    partial = sys.modules["airflow.providers.standard.operators.trigger_dagrun"].TriggerDagRunOperator.partial
    assert partial.call_args.kwargs["skip_when_already_exists"] is True
    assert partial.call_args.kwargs["trigger_dag_id"] == "edp_commit_error_backfill"


# ---- DAG 2 tasks -------------------------------------------------------------------------------------------------

def test_decide_defaults_to_report_mode(dag):
    run = types.SimpleNamespace(conf=event(dag))
    assert dag.decide(dag_run=run)["mode"] == "report"
    VARIABLES[dag.MODE_VARIABLE] = " ACT "
    assert dag.decide(dag_run=run)["mode"] == "act"
    VARIABLES[dag.MODE_VARIABLE] = "yes"
    with pytest.raises(_Fail):
        dag.decide(dag_run=run)
    with pytest.raises(_Fail, match="misses"):
        dag.decide(dag_run=types.SimpleNamespace(conf={}))


def test_launch_does_nothing_in_report_mode(dag, monkeypatch):
    monkeypatch.setattr(dag, "_connect", lambda: pytest.fail("no database call in report mode"))
    with pytest.raises(_Skip):
        dag.launch(1, ti=FakeTI({"decide": event(dag, mode="report")}))


def test_launch_calls_the_procedure_and_returns_the_run(dag, monkeypatch):
    cur = FakeCursor(outs=["AUTOBF_6277_20261111030013_A1", "key-1", "BACKFILL"])
    monkeypatch.setattr(dag, "_connect", lambda: FakeDB(cur))
    out = dag.launch(1, ti=FakeTI({"decide": event(dag)}))
    name, args = cur.calls[0]
    assert name == "ETLUSER.AIRFLOW_LAUNCH_BACKFILL" and args[:3] == [6277, "2026-11-11-03-00-13", 1]
    assert (out["run_name"], out["task_run_key"], out["mode"]) == ("AUTOBF_6277_20261111030013_A1", "key-1", "BACKFILL")


@pytest.mark.parametrize("code", [20913, 20914])
def test_launch_refusals_that_end_the_event(dag, monkeypatch, code):
    monkeypatch.setattr(dag, "_connect", lambda: FakeDB(FakeCursor(error=_OraError(f"ORA-{code}: x"))))
    ti = FakeTI({"decide": event(dag)})
    ti.current = "launch_1"
    with pytest.raises(_Skip):
        dag.launch(1, ti=ti)
    assert ti.pushed[("launch_1", "ended")].startswith(f"ORA-{code}")


@pytest.mark.parametrize("code", [20911, 20912, 20916])
def test_launch_other_refusals_fail_the_task(dag, monkeypatch, code):
    monkeypatch.setattr(dag, "_connect", lambda: FakeDB(FakeCursor(error=_OraError(f"ORA-{code}: x"))))
    with pytest.raises(_OraError):
        dag.launch(1, ti=FakeTI({"decide": event(dag)}))


def test_wait_reschedules_until_the_di_run_ends(dag, monkeypatch):
    launched = {"attempt": 1, "run_name": "AUTOBF_6277_20261111030013_A1", "task_run_key": "k", "mode": "BACKFILL"}
    ti = FakeTI({"decide": event(dag), "launch_1": launched})
    monkeypatch.setattr(dag, "_connect", lambda: FakeDB(FakeCursor(outs=["RUNNING", "x", None])))
    assert dag.backfill_finished(1, ti=ti) is False
    cur = FakeCursor(outs=["ERROR", "x", "boom"], audit=("ERROR", "Authorized committer (attemptNumber=0) failed"))
    monkeypatch.setattr(dag, "_connect", lambda: FakeDB(cur))
    done = dag.backfill_finished(1, ti=ti)
    assert done.is_done and done.xcom_value["outcome"] == "RETRY"
    assert cur.calls[1][1]["run_name"] == "AUTOBF_6277_20261111030013_A1"                  # audit matched by run name


def test_second_attempt_only_after_a_new_commit_error(dag):
    assert dag.check_first(ti=FakeTI({"wait_1": {"outcome": "RETRY"}})) == "launch_2"
    assert dag.check_first(ti=FakeTI({"wait_1": {"outcome": "FAILED"}})) == "report"
    assert dag.check_first(ti=FakeTI({"wait_1": {"outcome": "SUCCESS"}})) == "report"
    assert dag.check_first(ti=FakeTI({})) == "report"


def test_report_passes_only_when_the_slice_was_remade(dag):
    ok = {"outcome": "SUCCESS", "finished_at": "2026-11-11 04:10:00", "run_name": "r"}
    dag.report(ti=FakeTI({"decide": event(dag), "wait_1": ok}))
    dag.report(ti=FakeTI({"decide": event(dag, mode="report")}))                         # report mode: no alert
    dag.report(ti=FakeTI({"decide": event(dag), "wait_1": {"outcome": "RETRY"}, "wait_2": ok}))
    with pytest.raises(_Fail, match="NOT re-made"):
        dag.report(ti=FakeTI({"decide": event(dag), "wait_1": {"outcome": "RETRY"},
                               "wait_2": {"outcome": "RETRY"}}))
    with pytest.raises(_Fail, match="NOT re-made"):
        dag.report(ti=FakeTI({"decide": event(dag)}))                                     # launch failed
    ended = FakeTI({"decide": event(dag)})
    ended.pushed[("launch_1", "ended")] = "ORA-20913: full-load"
    dag.report(ti=ended)


# ---- SIT and PROD copies -----------------------------------------------------------------------------------------

def _diff(a, b):
    la, lb = a.read_text(encoding="utf-8").splitlines(), b.read_text(encoding="utf-8").splitlines()
    assert len(la) == len(lb), f"{a.name} and {b.name} differ in length"
    return [(x, y) for x, y in zip(la, lb) if x != y]


def test_prod_dag_differs_only_in_the_env_lines():
    diff = _diff(SIT_DAG, PRD_DAG)
    assert all(x.endswith("# ENV") or "# ENV " in x for x, _ in diff) and len(diff) == 3
    prod = load(PRD_DAG)
    assert (prod.CONN_ID, prod.WATCH_SCHEDULE, prod.ENVIRONMENT) == ("edp_prd_airflow", "@continuous", "PROD")
    assert _Dag.instances[0].kwargs["schedule"] == "@continuous"


def test_sql_copies_differ_only_in_database_workspace_and_app():
    diff = _diff(SIT_SQL, PRD_SQL)
    allowed = ("DEFINE EXPECTED_DB", "DEFINE WORKSPACE_OCID", "DEFINE APPLICATION_KEY", "DEFINE BACKFILL_TASK_KEY", "--")
    assert diff and all(x.startswith(allowed) and y.startswith(allowed) for x, y in diff)
    prd = PRD_SQL.read_text(encoding="utf-8")
    assert "DEFINE EXPECTED_DB = 'EXAMPLEDB_EDPPROD'" in prd
    assert "DEFINE BACKFILL_TASK_KEY = '00000000-0000-4000-8000-000000000002'" in prd
    assert "DEFINE BACKFILL_TASK_KEY = 'TO_BE_SET'" in SIT_SQL.read_text(encoding="utf-8")   # SIT: not built yet


def test_sql_builds_the_runner_arguments_of_0_3_2():
    sql = PRD_SQL.read_text(encoding="utf-8")
    for flag in ('"--postprocess-only","--clean-failed-slice"', '"--clean-only"', '"--ingestion-version"',
                 "'AUTOBF_' || p_table_id"):
        assert flag in sql
