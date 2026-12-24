"""Project DAG files: SIT (dags/) and PROD (infra/prod/dags/) copies, and the DAG import on a VM.

    python -m pytest tests/test_project_dags.py -q      # copy checks run anywhere; the import test where Airflow imports
"""
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SIT, PROD = ROOT / "dags", ROOT / "dags"
FILES = sorted(p.name for p in PROD.glob("edp_project_*.py")) + ["edp_source_probe.py"]


@pytest.mark.parametrize("name", FILES)
def test_sit_and_prod_copies_differ_only_on_env_lines(name):
    sit = (SIT / name).read_text().splitlines()
    prod = (PROD / name).read_text().splitlines()
    assert len(sit) == len(prod)
    diff = [(a, b) for a, b in zip(sit, prod) if a != b]
    assert all(a.rstrip().endswith("# ENV") and b.rstrip().endswith("# ENV") for a, b in diff), diff


def test_prod_copy_points_at_prod():
    text = (PROD / "edp_project_lib.py").read_text()
    assert 'CONN_ID = "edp_prd_airflow"' in text and 'DB_NAME = "EXAMPLEDB_EDPPROD"' in text


def test_pure_module_has_no_scheduler_words():
    # The DAG processor parses only files that contain both words; the pure module stays out of the DagBag.
    text = (PROD / "edp_project_logic.py").read_text().lower()
    assert "airflow" not in text or "dag" not in text


def test_prod_layout_is_flat():
    # setup_prod_vm.sh phase dags installs only top-level *.py files
    assert not [p for p in PROD.iterdir() if p.is_dir() and p.name != "__pycache__"]


@pytest.mark.parametrize("folder", [SIT, PROD], ids=["sit", "prod"])
def test_daily_03_shape(folder):
    pytest.importorskip("airflow")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(folder / "edp_project_daily_03.py"))
    assert bag.import_errors == {}
    dag = bag.get_dag("edp_project_daily_03")
    chain = ["prepare", "launch_ingestion", "wait_ingestion", "select_merges", "targets_l0", "merge_l0", "wait_legacy",
             "report"]
    assert set(dag.task_ids) == set(chain)
    for up, down in zip(chain, chain[1:]):
        assert up in dag.get_task(down).upstream_task_ids
    assert dag.max_active_runs == 1 and not dag.catchup
    assert dag.get_task("launch_ingestion").retries == 0
    assert dag.get_task("wait_ingestion").mode == "reschedule"
    assert dag.get_task("report").trigger_rule == "all_done"
    sys.modules.pop("edp_project_lib", None)        # the second folder imports its own copy


def test_every_project_has_one_dag_file_in_both_folders():
    import re
    text = (PROD / "edp_project_lib.py").read_text()
    ids = re.findall(r'_project\("([A-Z0-9_:]+)"', text)
    assert "DAILY_03" in ids and len(ids) == len(set(ids)) == 23       # DAILY_03 + batch A (13) + batch B (7) + DAILY_08_T + weekly (1)
    slugs = {i.lower().replace(":", "_") for i in ids}
    for folder in (SIT, PROD):
        files = {p.stem[len("edp_project_"):] for p in folder.glob("edp_project_*.py")} - {"lib", "logic"}
        assert files == slugs
    for i in ids:
        dag_file = (PROD / f"edp_project_{i.lower().replace(':', '_')}.py").read_text()
        assert f'PROJECTS["{i}"]' in dag_file


def test_schedules_are_daily_cron_slots():
    # DAILY_* groups run every day; WEEKLY_<DAY>_* groups once a week on that day (cron day of week, 0 = Sunday)
    import re
    text = (PROD / "edp_project_lib.py").read_text()
    days = {"SUN": "0", "MON": "1", "TUE": "2", "WED": "3", "THU": "4", "FRI": "5", "SAT": "6"}
    found = re.findall(r'_project\("([A-Z0-9_:]+)", "([^"]+)"', text)
    assert any(pid.startswith("WEEKLY_") for pid, _ in found)
    for pid, cron in found:
        m, h, *rest = cron.split()
        assert 0 <= int(m) < 60 and 0 <= int(h) < 24, (pid, cron)
        if pid.startswith("WEEKLY_"):
            assert rest == ["*", "*", days[pid.split("_")[1]]], (pid, cron)
        else:
            assert pid.startswith("DAILY_") and rest == ["*", "*", "*"], (pid, cron)


def test_direct_dataflow_launch_is_set_up_only_in_prod():
    prod = (PROD / "edp_project_lib.py").read_text()
    sit = (SIT / "edp_project_lib.py").read_text()
    assert 'DF_APPLICATION_ID = "ocid1.dataflowapplication.oc1.eu-frankfurt-1.' in prod
    assert "DF_APPLICATION_ID = None" in sit and "DF_COMPARTMENT_ID = None" in sit


def test_merges_values_are_known():
    import re
    text = (PROD / "edp_project_lib.py").read_text()
    assert 'MERGES = ("airflow", "legacy", "switch")' in text
    assert all(v in ("airflow", "legacy", "switch") for v in re.findall(r'merges="(\w+)"', text))


def test_core_cluster_merges_follow_the_switch():
    # Scripts of these projects read tables of each other's projects: their merge tasks wait per table for upstreams of
    # other projects; the Airflow Variable edp_core_merges decides airflow / legacy (rollback without a deploy).
    import re
    text = (PROD / "edp_project_lib.py").read_text()
    switch = set(re.findall(r'_project\("([A-Z0-9_:]+)"[^\n]*merges="switch"', text))
    assert switch == {"DAILY_00", "DAILY_00:00_V2", "DAILY_01", "DAILY_01:00_V2", "DAILY_02", "DAILY_20:00"}
    assert 'merges="legacy"' not in text


def test_notify_is_called_only_from_prod():
    prod = (PROD / "edp_project_lib.py").read_text()
    sit = (SIT / "edp_project_lib.py").read_text()
    assert 'NOTIFY_URL = "http://10.0.0.12:8080/notifyJob/"' in prod
    assert "NOTIFY_URL = None" in sit
    assert (SIT / "edp_dwh_rerun.py").read_text() == (PROD / "edp_dwh_rerun.py").read_text()


def test_merge_tasks_retry_long_enough_for_the_upstream_wait():
    # the wait of a 00:00 slot until WAIT_UNTIL (08:30) must fit into the retries x 10 min of a merge task
    import re
    text = (PROD / "edp_project_lib.py").read_text()
    h, m = map(int, re.search(r"WAIT_UNTIL = \((\d+), (\d+)\)", text).groups())
    tries = int(re.search(r'cfg.merge_pool, cfg.merge_parallel, tries=(\d+)\)', text).group(1))
    assert tries * 10 >= h * 60 + m


def test_launch_values_are_known():
    import re
    text = (PROD / "edp_project_lib.py").read_text()
    assert 'LAUNCHES = ("di", "dataflow")' in text
    assert all(v in ("di", "dataflow") for v in re.findall(r'launch="(\w+)"', text))


@pytest.mark.parametrize("folder", [SIT, PROD], ids=["sit", "prod"])
def test_daily_04_30_b_waits_for_its_source(folder):
    pytest.importorskip("airflow")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(folder / "edp_project_daily_04_30_b.py"))
    assert bag.import_errors == {}
    dag = bag.get_dag("edp_project_daily_04_30_b")
    ready = dag.get_task("wait_source")
    assert ready.upstream_task_ids == {"prepare"}
    assert dag.get_task("launch_ingestion").upstream_task_ids == {"wait_source"}
    assert ready.mode == "reschedule" and ready.poke_interval == 600
    sys.modules.pop("edp_project_lib", None)


def test_only_the_aging_project_has_a_source_check():
    import re
    text = (PROD / "edp_project_lib.py").read_text()
    with_check = re.findall(r'_project\("([A-Z0-9_:]+)"[^)]*source_ready=', text)
    assert with_check == ["DAILY_04:30_B"]


class _TI:
    def __init__(self, prep):
        self.prep = prep

    def xcom_pull(self, task_ids=None):
        return self.prep if task_ids == "prepare" else None


def test_wait_source_decisions(monkeypatch):
    pytest.importorskip("airflow")
    from datetime import datetime, timedelta

    import pendulum
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(PROD / "edp_project_daily_04_30_b.py"))
    lib = sys.modules["edp_project_lib"]
    poke = bag.get_dag("edp_project_daily_04_30_b").get_task("wait_source").python_callable
    now = pendulum.now("Etc/GMT-1").naive().replace(microsecond=0)
    early, late = (now - timedelta(hours=1)).isoformat(sep=" "), (now - timedelta(hours=7)).isoformat(sep=" ")
    src_now = now.isoformat(sep=" ")
    mid = {"rows": 45000, "max_day": now.replace(hour=0, minute=0, second=0).isoformat(sep=" "),
           "last_write": src_now, "source_now": src_now}
    full = {**mid, "rows": 127300, "last_write": (now - timedelta(minutes=30)).isoformat(sep=" ")}
    monkeypatch.setattr(lib, "base_rows", lambda sr: 128000)

    assert poke(ti=_TI({"mode": "shadow", "slot": early})).is_done          # shadow never waits, never probes

    monkeypatch.setattr(lib, "probe_source", lambda sr: mid)
    r = poke(ti=_TI({"mode": "own", "slot": early}))
    assert not r.is_done and "build still running" in r.xcom_value["why"]
    r = poke(ti=_TI({"mode": "own", "slot": late}))                          # past slot + 6.5 h: launch anyway
    assert r.is_done and r.xcom_value["gave_up"] is True

    def boom(sr):
        raise RuntimeError("ORA-12541: no listener")
    monkeypatch.setattr(lib, "probe_source", boom)
    r = poke(ti=_TI({"mode": "own", "slot": early}))
    assert not r.is_done and "probe failed" in r.xcom_value["why"]

    monkeypatch.setattr(lib, "probe_source", lambda sr: full)
    r = poke(ti=_TI({"mode": "own", "slot": early}))
    assert r.is_done and r.xcom_value["ready"] is True
    assert isinstance(datetime.fromisoformat(early), datetime)
    sys.modules.pop("edp_project_lib", None)


@pytest.mark.parametrize("folder", [SIT, PROD], ids=["sit", "prod"])
def test_rerun_dag_shape(folder):
    pytest.importorskip("airflow")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(folder / "edp_dwh_rerun.py"))
    assert bag.import_errors == {}
    dag = bag.get_dag("edp_dwh_rerun")
    assert dag.max_active_runs == 1 and not dag.catchup
    assert "find_targets" in dag.get_task("targets_l0").upstream_task_ids
    assert dag.get_task("targets_l1").trigger_rule == "all_done"
    assert dag.get_task("report").trigger_rule == "all_done"
    assert "merge_l7" in dag.get_task("report").upstream_task_ids
    sys.modules.pop("edp_project_lib", None)


@pytest.mark.parametrize("folder", [SIT, PROD], ids=["sit", "prod"])
def test_core_project_levels_do_not_block_each_other(folder):
    pytest.importorskip("airflow")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(folder / "edp_project_daily_00.py"))
    assert bag.import_errors == {}
    dag = bag.get_dag("edp_project_daily_00")
    for k in range(4):
        assert dag.get_task(f"targets_l{k}").trigger_rule == "all_done"
        assert dag.get_task(f"merge_l{k}").retries == 60
    assert "merge_l2" in dag.get_task("targets_l3").upstream_task_ids
    sys.modules.pop("edp_project_lib", None)


# ---- merge task: upstream wait, runner outcome, notifyJob (no database, no network) ----------------------------------

def _lib():
    pytest.importorskip("airflow")
    sys.modules.pop("edp_project_lib", None)
    sys.path.insert(0, str(PROD))
    import edp_project_lib as lib
    return lib


class _PushTI:
    def __init__(self):
        self.pushed = []

    def xcom_push(self, key, value):
        self.pushed.append((key, value))


class _Cur:
    """Fake cursor: callproc raises `exc` (or nothing); the refusal query returns `reason`."""
    def __init__(self, exc=None, reason=None):
        self.exc, self.reason = exc, reason

    def callproc(self, name, keyword_parameters=None):
        if self.exc:
            raise self.exc

    def execute(self, sql, **binds):
        pass

    def fetchone(self):
        return (self.reason,)


def _connect_with(cur):
    from contextlib import contextmanager

    @contextmanager
    def fake(action="project"):
        yield cur
    return fake


def test_run_merge_classifies_runner_outcomes(monkeypatch):
    lib = _lib()
    from airflow.sdk.exceptions import AirflowFailException

    monkeypatch.setattr(lib, "connect", _connect_with(_Cur()))
    lib.run_merge("base_a")                                                  # loaded
    monkeypatch.setattr(lib, "connect", _connect_with(_Cur(RuntimeError("ORA-20902: 1 table(s) not loaded"))))
    with pytest.raises(lib.MergeError):                                      # ran and failed: notifyJob still posted
        lib.run_merge("base_a")
    for reason in ("Refused: base_a BUSY (itself)", "Refused: base_up BUSY; base_x RAW_NEWER (...)"):
        monkeypatch.setattr(lib, "connect", _connect_with(_Cur(RuntimeError("ORA-20901: refused"), reason)))
        with pytest.raises(RuntimeError) as e:                               # retried by the task
            lib.run_merge("base_a")
        assert not isinstance(e.value, AirflowFailException) and "retried later" in str(e.value)
    monkeypatch.setattr(lib, "connect", _connect_with(_Cur(RuntimeError("ORA-20901: refused"),
                                                           "Refused: stale upstream: base_up RAW_FAILED (...)")))
    with pytest.raises(AirflowFailException):
        lib.run_merge("base_a")
    sys.modules.pop("edp_project_lib", None)


def test_notify_switch_retries_and_answer(monkeypatch):
    lib = _lib()
    import io
    import urllib.request

    monkeypatch.setattr(lib, "NOTIFY_TRIES", (0, 0, 0))
    monkeypatch.setattr(lib, "variable", lambda key, default: "off")
    assert lib.notify("base_a") == "off"
    monkeypatch.setattr(lib, "variable", lambda key, default: "on")
    calls = []

    class _Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def urlopen(req, timeout):
        calls.append(json.loads(req.data))
        assert req.get_method() == "POST" and req.get_header("Content-type") == "application/json"
        if len(calls) == 1:
            raise OSError("connection reset")
        return _Resp(b'{"processId": 7, "status": "SUCCESS", "message": "Batch started successfully."}')

    import json
    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    assert lib.notify("base_a") == "ok 7"
    assert calls == [{"jobName": "base_a", "value": "0"}] * 2

    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout: (_ for _ in ()).throw(OSError("refused")))
    assert lib.notify("base_a").startswith("failed: refused")
    sys.modules.pop("edp_project_lib", None)


def test_merge_target_waits_fails_and_posts_notify(monkeypatch):
    lib = _lib()
    from datetime import datetime

    from airflow.sdk.exceptions import AirflowFailException

    slot = datetime(2026, 12, 23, 0, 0)
    posted = []
    monkeypatch.setattr(lib, "notify", lambda t: posted.append(t) or "ok 1")

    monkeypatch.setattr(lib, "tonight_states", lambda since, ups: {"base_up": (False, "RUNNING")})
    monkeypatch.setattr(lib, "run_merge", lambda t: pytest.fail("runner called while waiting"))
    with pytest.raises(RuntimeError) as e:
        lib.merge_target("base_a", ["base_up"], slot, _PushTI())
    assert not isinstance(e.value, AirflowFailException) and "checked again" in str(e.value)

    monkeypatch.setattr(lib, "tonight_states", lambda since, ups: {"base_up": (False, "ERROR")})
    with pytest.raises(AirflowFailException, match="upstream base_up failed tonight"):
        lib.merge_target("base_a", ["base_up"], slot, _PushTI())
    assert posted == []                                                      # nothing ran: no notifyJob

    monkeypatch.setattr(lib, "tonight_states", lambda since, ups: {"base_up": (True, "SUCCESS")})
    monkeypatch.setattr(lib, "run_merge", lambda t: None)
    assert lib.merge_target("base_a", ["base_up"], slot, _PushTI()) == "base_a" and posted == ["base_a"]

    def failed(t):
        raise lib.MergeError("base_b: ORA-20902")
    monkeypatch.setattr(lib, "run_merge", failed)
    with pytest.raises(AirflowFailException):
        lib.merge_target("base_b", [], slot, _PushTI())
    assert posted == ["base_a", "base_b"]                                    # posted after a failed script too

    ti = _PushTI()
    monkeypatch.setattr(lib, "run_merge", lambda t: None)
    monkeypatch.setattr(lib, "notify", lambda t: "failed: refused")
    assert lib.merge_target("base_c", [], slot, ti) == "base_c"              # MERGE counts as loaded
    assert ti.pushed == [("notify", "base_c: failed: refused")]
    sys.modules.pop("edp_project_lib", None)


def test_tonight_starts_20_00_local_the_day_before():
    lib = _lib()
    from datetime import datetime

    assert lib.tonight_start_utc(datetime(2026, 12, 23, 0, 30)) == "2026-12-22 17:00:00"
    assert lib.tonight_start_utc(datetime(2026, 12, 23, 8, 45)) == "2026-12-22 17:00:00"
    sys.modules.pop("edp_project_lib", None)


def test_core_switch_follows_the_variable(monkeypatch):
    lib = _lib()
    core, other = lib.PROJECTS["DAILY_01"], lib.PROJECTS["DAILY_03"]
    monkeypatch.setattr(lib, "variable", lambda key, default: default)
    assert not core.airflow_merges and other.airflow_merges                 # default: legacy keeps the core cluster
    monkeypatch.setattr(lib, "variable", lambda key, default: " Airflow ")
    assert core.airflow_merges
    sys.modules.pop("edp_project_lib", None)
