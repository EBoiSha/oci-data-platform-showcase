"""0.3.1 --postprocess-only: re-make a missed RAW slice. Same harness as test_batch_runner.py (real framework 1.1
lifecycle, fake Spark/metadata); the slice listing and the storage rows are faked here."""
import pytest

import test_batch_runner as base
from test_batch_runner import PROCESS_DATE, RUN_NAME, TABLES, env  # noqa: F401  (fixture)

MISSED = "2026-11-05-04-00-10"
JOBS = ["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS", "DAILY_00_B.RAW_APP_CORE.POSSIBLE_DUPLICATES"]


def storage(job):
    project, schema, table = job.split(".")
    return {"TABLE_ID": TABLES[job][0], "HOST": "oci://prod@ns", "LOCATION": f"/raw/{table.lower()}/",
            "PARTITION_NAME": "load_dt"}


def uri(job, date=MISSED):
    s = storage(job)
    return f"{s['HOST']}{s['LOCATION']}load_dt={date}"


@pytest.fixture
def pp(env, monkeypatch):  # noqa: F811
    """Every delta slice of MISSED holds parquet, every RAW slice is absent; tests change SLICES as needed."""
    slices = {}
    for job in JOBS:
        slices[uri(job + "_DELTA")] = [("part-00000-a.snappy.parquet", True), ("_SUCCESS", True)]
        slices[uri(job)] = None
    rows = {job: [storage(job)] for job in TABLES}

    class Catalog(base.FakeVersionCatalog):
        def table_storage(self, project_id, schema_name, table_name):
            return rows.get(f"{project_id}.{schema_name}.{table_name}", [])

    monkeypatch.setattr(env.dist, "BatchCatalog", Catalog)
    monkeypatch.setattr(env.dist.BatchRunner, "_slice_entries", lambda self, u: slices.get(u))
    env.slices, env.rows = slices, rows
    return env


def run_pp(env, jobs=JOBS, date=MISSED, extra=()):
    argv = ["--jobs", ",".join(jobs), "--process-date", date, "--ingestion-version", base.INGESTION_VERSION,
            "--postprocess-only", *extra]
    return env.dist.run_batch(argv, delta_job_loaders=env.loaders, postprocess_job_loader=env.post_loader)


def test_runs_only_the_postprocess_with_the_missed_date(pp):
    results = run_pp(pp)
    audit = pp.services[0].audit
    assert sorted(audit) == sorted(f"{RUN_NAME}:{TABLES[j][0]}" for j in JOBS)          # base rows only
    assert all(row["RUN_STATUS"] == "SUCCESS" for row in audit.values())
    assert set(base.REC.seen) == set(JOBS)                                              # no _DELTA job ran
    assert {s["process_date"] for s in base.REC.seen.values()} == {MISSED}
    assert all("delta" not in r and r["status"] == "SUCCESS" for r in results)
    assert all(row["WATERMARK_VALUE"] is None for row in audit.values())            # no watermark written


def test_existing_raw_slice_refuses_the_whole_run(pp):
    pp.slices[uri(JOBS[1])] = [("part-00000-x.snappy.parquet", True), ("_SUCCESS", True)]
    with pytest.raises(pp.dist.BatchPreflightError, match="already holds 1 data file"):
        run_pp(pp)
    assert pp.services[0].audit == {}                                                   # nothing started
    assert base.REC.seen == {}
    assert base.fakes.SparkSession._instance.stopped == 1


def test_temporary_folder_in_raw_slice_is_refused(pp):
    pp.slices[uri(JOBS[0])] = [("_temporary", False)]
    with pytest.raises(pp.dist.BatchPreflightError, match="_temporary"):
        run_pp(pp)
    assert pp.services[0].audit == {}


def test_empty_or_missing_delta_slice_is_refused(pp):
    pp.slices[uri(JOBS[0] + "_DELTA")] = [("_SUCCESS", True)]
    pp.slices.pop(uri(JOBS[1] + "_DELTA"))
    with pytest.raises(pp.dist.BatchPreflightError) as e:
        run_pp(pp)
    assert str(e.value).count("the _DELTA slice holds no data file") == 2


def test_empty_raw_folder_left_by_cleanup_is_accepted(pp):
    pp.slices[uri(JOBS[0])] = []                    # the folder exists, nothing in it (USAGE_STATS after 01)
    run_pp(pp)
    assert len(pp.services[0].audit) == 2


def test_table_without_delta_row_is_refused(pp):
    pp.rows.pop(JOBS[0] + "_DELTA")
    with pytest.raises(pp.dist.BatchPreflightError, match="found 1 and 0"):
        run_pp(pp)


def test_failed_postprocess_is_reported_and_batch_continues(pp):
    base.REC.fail.add(JOBS[0])
    with pytest.raises(RuntimeError, match="1 FAILED OR NOT STARTED TABLE"):
        run_pp(pp)
    audit = pp.services[0].audit
    assert audit[f"{RUN_NAME}:{TABLES[JOBS[0]][0]}"]["RUN_STATUS"] == "ERROR"
    assert audit[f"{RUN_NAME}:{TABLES[JOBS[1]][0]}"]["RUN_STATUS"] == "SUCCESS"


@pytest.mark.parametrize("argv", [
    ["--project", "DAILY_02_B", "--process-date", MISSED, "--postprocess-only"],
    ["--jobs", JOBS[0], "--process-date", MISSED, "--ingestion-version", "2.0.1", "--postprocess-only",
     "--table-timeout-minutes", "30"],
])
def test_argument_rules(pp, argv):
    with pytest.raises(SystemExit):
        pp.dist.parse_batch_arguments(argv)


def test_normal_run_ignores_the_preflight(pp, monkeypatch):
    def boom(self, u):
        raise AssertionError("listing in a normal run")
    monkeypatch.setattr(pp.dist.BatchRunner, "_slice_entries", boom)
    base.run(pp, JOBS)
    assert len(pp.services[0].audit) == 4                                               # delta + postprocess each


def test_slice_uri_matches_the_framework_path():
    from edp_data_engineering.util.edpspark_util import EdpSparkUtil
    import types
    from datetime import datetime
    dist = base.load_dist()
    ctx = types.SimpleNamespace(host="oci://prod@examplens", location="/raw/app/core/usage_stats/",
                                partition_name="load_dt", read_start_date=None, read_end_date=None)
    framework = EdpSparkUtil.build_table_path(ctx, datetime.strptime(MISSED, "%Y-%m-%d-%H-%M-%S"))
    ours = dist.slice_uri({"HOST": ctx.host, "LOCATION": ctx.location, "PARTITION_NAME": "load_dt"}, MISSED)
    assert ours == framework == "oci://prod@examplens/raw/app/core/usage_stats/load_dt=2026-11-05-04-00-10"
