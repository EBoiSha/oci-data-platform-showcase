"""0.2.0 --project mode: plan from the context table, parts, exclusions, full-load tables, time limits.
Same harness as test_batch_runner.py (real framework lifecycle, fake Spark / metadata). Run: python -m pytest tests -q
"""
import hashlib
import json
from datetime import datetime, timedelta

import pytest

import fakes
import test_batch_runner as base
from test_batch_runner import PROCESS_DATE, RUN_NAME, TABLES, env  # noqa: F401  (fixture)

PROJECT = "DAILY_99_B"
# base TABLE_ID -> (TABLE_NAME, delta TABLE_ID or None, minutes per night: delta, postprocess; None = no history)
GROUP = {
    9001: ("T_LONG", 9000, (3.0, 5.0)),
    9003: ("T_MID", 9002, (1.0, 3.0)),
    9005: ("T_SHORT", 9004, (0.5, 0.5)),
    9007: ("T_SHORT2", 9006, (0.5, 0.5)),
    9008: ("T_FULL", None, (2.0, 0.0)),        # no _DELTA row: one full-load step
    9010: ("T_NEW", 9009, None),               # no history
    9012: ("T_HEAVY", 9011, (10.0, 20.0)),     # kept on per-table DI by the launcher
}
SCHEMA = "RAW_TEST"
GROUP_TABLES = {}
for tid, (name, did, _) in GROUP.items():
    GROUP_TABLES[f"{PROJECT}.{SCHEMA}.{name}"] = (tid, {})
    if did:
        GROUP_TABLES[f"{PROJECT}.{SCHEMA}.{name}_DELTA"] = (did, {"edpspark.incremental_column": "ORA_ROWSCN"})


class FakeCatalog:
    calls = []
    version = "2.0.1"                     # EDP_BATCH_GROUP_CFG.INGESTION_VERSION of PROJECT

    def __init__(self, pool):
        self.pool = pool

    def ingestion_version(self, project_id):
        FakeCatalog.calls.append(("version", project_id))
        return FakeCatalog.version if project_id == PROJECT else None

    def project_tables(self, project_id):
        FakeCatalog.calls.append(("tables", project_id))
        return [{"TABLE_ID": tid, "SCHEMA_NAME": SCHEMA, "TABLE_NAME": name, "DELTA_TABLE_ID": did}
                for tid, (name, did, _) in GROUP.items()]

    def step_times(self, project_id, window_start, window_end):
        FakeCatalog.calls.append(("times", project_id, window_start, window_end))
        rows = []
        for night in range(1, 6):
            day = datetime(2026, 10, 22) - timedelta(days=night)
            for tid, (_, did, minutes) in GROUP.items():
                if minutes is None:
                    continue
                delta_min, post_min = minutes
                start = day.replace(hour=23, minute=58)                   # delta before midnight ...
                if did:
                    rows.append({"TABLE_ID": did, "START_TIME": start, "END_TIME": start + timedelta(minutes=delta_min)})
                    start = day + timedelta(days=1, minutes=3)            # ... postprocess after: same night
                    rows.append({"TABLE_ID": tid, "START_TIME": start, "END_TIME": start + timedelta(minutes=post_min)})
                else:
                    rows.append({"TABLE_ID": tid, "START_TIME": start, "END_TIME": start + timedelta(minutes=delta_min)})
        return rows


@pytest.fixture
def proj(env, monkeypatch):  # noqa: F811
    FakeCatalog.calls = []
    monkeypatch.setattr(FakeCatalog, "version", "2.0.1")
    monkeypatch.setattr(env.dist, "BatchCatalog", FakeCatalog)
    for job, value in GROUP_TABLES.items():          # removed again after the test
        monkeypatch.setitem(TABLES, job, value)
    return env


def run_project(env, capsys, part="1/1", exclude="9012", threads=1, extra=()):
    argv = ["--project", PROJECT, "--part", part, "--process-date", PROCESS_DATE, "--threads", str(threads)]
    if exclude:
        argv += ["--exclude-table-ids", exclude]
    argv += list(extra)
    capsys.readouterr()
    try:
        env.dist.run_batch(argv, delta_job_loaders=env.loaders, postprocess_job_loader=env.post_loader)
        error = None
    except RuntimeError as e:
        error = e
    out = capsys.readouterr().out
    summary = json.loads(next(l for l in out.splitlines() if l.startswith("BATCH_SUMMARY ")).split(" ", 1)[1])
    return summary, error


def audited_base_ids(service):
    ids = {row["TABLE_ID"] for row in service.audit.values()}
    return {tid for tid in GROUP if tid in ids}


def test_parts_cover_the_group_exactly_once(proj, capsys):
    seen, fingerprints = [], set()
    for k in (1, 2, 3):
        fakes.reset_session(base.BASE_CONF)
        summary, error = run_project(proj, capsys, part=f"{k}/3")
        assert error is None
        fingerprints.add(summary["plan"]["fingerprint"])
        seen.append(audited_base_ids(proj.services[-1]))
    assert len(fingerprints) == 1                                   # every part computed the same split
    union = set().union(*seen)
    assert union == set(GROUP) - {9012}                             # all tables except the DI one ...
    assert sum(len(s) for s in seen) == len(union)                  # ... each in exactly one part
    assert 9012 not in union


def test_split_is_balanced_longest_first(proj, capsys):
    summary, _ = run_project(proj, capsys, part="1/2")
    parts = summary["plan"]["parts"]
    assert parts[0]["table_ids"][0] == 9001                         # 8 min: first table of part 1
    assert parts[1]["table_ids"][0] == 9003                         # 4 min: first table of part 2
    assert abs(parts[0]["est_minutes"] - parts[1]["est_minutes"]) <= 4.0
    order = [e[1] for e in proj.services[0].events if e[0] == "start"]
    assert order[0] == f"{RUN_NAME}:9000"                           # longest table starts first


def test_full_load_table_runs_one_step_with_the_base_job(proj, capsys):
    run_project(proj, capsys)
    audit = proj.services[0].audit
    assert audit[f"{RUN_NAME}:9008"]["TABLE_NAME"] == f"{PROJECT}.{SCHEMA}.T_FULL"
    assert audit[f"{RUN_NAME}:9008"]["RUN_STATUS"] == "SUCCESS"
    assert not [j for j in base.REC.seen if j.startswith(f"{PROJECT}.{SCHEMA}.T_FULL_")]
    # delta tables still run delta then postprocess
    assert audit[f"{RUN_NAME}:9000"]["TABLE_NAME"].endswith("T_LONG_DELTA")
    assert audit[f"{RUN_NAME}:9001"]["RUN_STATUS"] == "SUCCESS"


def test_excluded_and_unknown_ids(proj, capsys):
    summary, error = run_project(proj, capsys, exclude="9012,4242")
    assert error is None
    assert summary["plan"]["excluded"] == [9012]
    assert summary["plan"]["excluded_unknown"] == [4242]
    assert 9012 not in audited_base_ids(proj.services[0])


def test_no_history_table_gets_the_median_estimate(proj, capsys):
    summary, _ = run_project(proj, capsys)
    assert summary["plan"]["no_history"] == [9010]
    assert summary["plan"]["default_minutes"] == 2.0               # median of 8, 4, 1, 1, 2


def test_timing_window_ends_at_midnight_of_the_process_date(proj, capsys):
    run_project(proj, capsys)
    _, project, start, end = next(c for c in FakeCatalog.calls if c[0] == "times")
    assert project == PROJECT
    assert end == datetime(2026, 10, 22) and start == datetime(2026, 9, 22)


def test_deadline_stops_new_tables(proj, capsys, monkeypatch):
    started = []
    real = proj.dist.BatchRunner.run_table

    def run_table(self, table):
        started.append(table.table_id)
        return real(self, table)

    monkeypatch.setattr(proj.dist.BatchRunner, "run_table", run_table)
    monkeypatch.setattr(proj.dist.BatchRunner, "_deadline_passed", lambda self: len(started) > 2)
    summary, error = run_project(proj, capsys)
    assert error is not None and "NOT STARTED" in str(error)
    assert len(summary["not_started"]) == len(GROUP) - 1 - 2
    audit = proj.services[0].audit
    assert not any(r["RUN_STATUS"] == "RUNNING" for r in audit.values())
    assert audited_base_ids(proj.services[0]) == set(started[:2])  # nothing of the not-started tables


def test_table_timeout_cancels_the_delta_and_skips_its_postprocess(proj, capsys, monkeypatch):
    monkeypatch.setattr(proj.dist.BatchRunner, "WATCHDOG_INTERVAL_SECONDS", 0.02)
    monkeypatch.setattr(proj.dist.BatchRunner, "SECONDS_PER_MINUTE", 0.05)
    base.REC.hang[f"{PROJECT}.{SCHEMA}.T_MID_DELTA"] = 5.0
    summary, error = run_project(proj, capsys, extra=["--table-timeout-minutes", "1"])
    assert error is not None
    audit = proj.services[0].audit
    assert audit[f"{RUN_NAME}:9002"]["RUN_STATUS"] == "ERROR"      # delta cancelled, audited as ERROR
    assert f"{RUN_NAME}:9003" not in audit                         # its postprocess never started
    assert audit[f"{RUN_NAME}:9001"]["RUN_STATUS"] == "SUCCESS"    # other tables unaffected
    result = next(r for r in summary["results"] if r["table_id"] == 9003)
    assert result["delta"]["error"].startswith("TABLE TIMEOUT")
    assert f"{PROJECT}.{SCHEMA}.T_MID" in fakes.SparkSession._instance.sparkContext.cancel_calls
    assert not any(r["RUN_STATUS"] == "RUNNING" for r in audit.values())


def test_postprocess_is_never_cancelled(proj, capsys, monkeypatch):
    monkeypatch.setattr(proj.dist.BatchRunner, "WATCHDOG_INTERVAL_SECONDS", 0.02)
    monkeypatch.setattr(proj.dist.BatchRunner, "SECONDS_PER_MINUTE", 0.05)
    base.REC.hang[f"{PROJECT}.{SCHEMA}.T_MID"] = 0.3                # postprocess slower than the limit
    summary, error = run_project(proj, capsys, extra=["--table-timeout-minutes", "1"])
    assert error is None
    assert proj.services[0].audit[f"{RUN_NAME}:9003"]["RUN_STATUS"] == "SUCCESS"
    assert fakes.SparkSession._instance.sparkContext.cancel_calls == []


def test_threads_with_parts(proj, capsys):
    base.REC.sleep = 0.02
    summary, error = run_project(proj, capsys, part="2/2", threads=3)
    assert error is None
    mine = set(summary["plan"]["parts"][1]["table_ids"])
    assert audited_base_ids(proj.services[0]) == mine


@pytest.mark.parametrize("argv", [
    ["--project", "P", "--jobs", "A.B.C"],
    ["--jobs", "A.B.C", "--part", "1/2"],
    ["--jobs", "A.B.C", "--exclude-table-ids", "1"],
    ["--project", "P", "--part", "3/2"],
    ["--project", "P", "--part", "0/1"],
    ["--project", "P", "--part", "9/9"],
    ["--project", "P", "--part", "x"],
    ["--project", "P", "--exclude-table-ids", "1,a"],
    ["--project", "A.B"],
    ["--project", "P", "--threads", "9"],
    ["--project", "P", "--max-run-minutes", "0"],
    ["--project", "P", "--table-timeout-minutes", "0"],
])
def test_argument_rules(env, argv):  # noqa: F811
    with pytest.raises(SystemExit):   # a valid version, so each case fails for its own rule
        env.dist.parse_batch_arguments(argv + ["--process-date", PROCESS_DATE, "--ingestion-version", "2.0.1"])


def test_project_arguments_parse(env):  # noqa: F811
    a = env.dist.parse_batch_arguments(["--project", PROJECT, "--part", "2/3", "--exclude-table-ids", "1, 2",
                                        "--process-date", PROCESS_DATE, "--threads", "3", "--max-run-minutes", "90",
                                        "--table-timeout-minutes", "45"])
    assert (a.project, a.part, a.exclude_table_ids, a.threads, a.max_run_minutes, a.table_timeout_minutes) == \
        (PROJECT, (2, 3), {1, 2}, 3, 90, 45)
    assert a.job_names is None


def test_estimate_groups_steps_by_night_and_trims_peaks(env):  # noqa: F811
    rows = []
    for d, minutes in enumerate([2, 2, 2, 2, 30]):                  # one 30-min night = incident (> 3 x median)
        day = datetime(2026, 10, 10) + timedelta(days=d)
        rows.append({"TABLE_ID": 1, "START_TIME": day.replace(hour=23, minute=59), "END_TIME": day.replace(hour=23, minute=59) + timedelta(minutes=1)})
        start = day + timedelta(days=1, minutes=2)
        rows.append({"TABLE_ID": 2, "START_TIME": start, "END_TIME": start + timedelta(minutes=minutes - 1)})
    assert env.dist.estimate_minutes(rows, {1: 2}, {2}) == {2: 2.0}


def test_build_parts_is_deterministic(env):  # noqa: F811
    T = env.dist.BatchTable
    tables = [T(f"P.S.T{i}", i, True, m) for i, m in enumerate([5, 5, 3, 3, 2, 2, 1, 1])]
    a = env.dist.build_parts(tables, 3)
    b = env.dist.build_parts(list(reversed(tables)), 3)
    assert [[t.table_id for t in p] for p in a] == [[t.table_id for t in p] for p in b]
    assert env.dist.plan_fingerprint(a) == env.dist.plan_fingerprint(b)


@pytest.mark.parametrize("version,sha", [("0.1.0", "a565a31047c093a2"), ("0.2.0", "5da905fb13313a2d"),
                                         ("0.3.0", "e92e99ad71255e25")])
def test_deployed_scripts_are_untouched(version, sha):
    path = base.ROOT / "dist" / f"batch_ingestion-{version}.py"
    assert hashlib.sha256(path.read_bytes()).hexdigest().startswith(sha)
