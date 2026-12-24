"""0.3.3 --job-dates: several missed slices with a different process date per table in one run. Same harness as
test_postprocess_only.py (real framework 1.1 lifecycle, fake Spark/metadata, faked slice listing)."""
import pytest

import test_batch_runner as base
from test_batch_runner import RUN_NAME, TABLES, env  # noqa: F401  (fixture)

JOBS = ["DAILY_02_B.RAW_APP_CORE2.CASE_GROUPS", "DAILY_00_B.RAW_APP_CORE.POSSIBLE_DUPLICATES",
        "DAILY_02_B.RAW_ERP_APPS.HR_OPERATING_UNITS", "DAILY_02_B.RAW_ERP_APPS.XX_CUSTOMER_GROUP"]
DATES = {JOBS[0]: "2025-02-11-03-53-19", JOBS[1]: "2026-06-05-03-52-24",
         JOBS[2]: "2025-12-26-03-08-01", JOBS[3]: "2026-09-15-04-16-44"}


def storage(job):
    _, _, table = job.split(".")
    return {"TABLE_ID": TABLES[job][0], "HOST": "oci://prod@ns", "LOCATION": f"/raw/{table.lower()}/",
            "PARTITION_NAME": "load_dt"}


def uri(job, date):
    s = storage(job)
    return f"{s['HOST']}{s['LOCATION']}load_dt={date}"


@pytest.fixture
def jd(env, monkeypatch):  # noqa: F811
    """Each table's _DELTA slice of ITS date holds parquet, its RAW slice of that date is absent."""
    slices = {}
    for job, date in DATES.items():
        slices[uri(job + "_DELTA", date)] = [("part-00000-a.snappy.parquet", True), ("_SUCCESS", True)]
        slices[uri(job, date)] = None
    rows = {job: [storage(job)] for job in TABLES}
    listed = []

    class Catalog(base.FakeVersionCatalog):
        def table_storage(self, project_id, schema_name, table_name):
            return rows.get(f"{project_id}.{schema_name}.{table_name}", [])

    def entries(self, u):
        listed.append(u)
        return slices.get(u)

    monkeypatch.setattr(env.dist, "BatchCatalog", Catalog)
    monkeypatch.setattr(env.dist.BatchRunner, "_slice_entries", entries)
    env.slices, env.listed = slices, listed
    return env


def run_jd(env, dates=None, threads=1, extra=()):
    dates = dates or DATES
    argv = ["--job-dates", ",".join(f"{j}={d}" for j, d in dates.items()), "--ingestion-version",
            base.INGESTION_VERSION, "--postprocess-only", "--threads", str(threads), *extra]
    return env.dist.run_batch(argv, delta_job_loaders=env.loaders, postprocess_job_loader=env.post_loader)


def test_each_table_runs_with_its_own_process_date(jd):
    results = run_jd(jd)
    assert {j: s["process_date"] for j, s in base.REC.seen.items()} == DATES          # job arguments per table
    assert {r["table"]: r["process_date"] for r in results} == DATES                    # recorded in the summary
    assert all("delta" not in r and r["status"] == "SUCCESS" for r in results)
    audit = jd.services[0].audit
    assert sorted(audit) == sorted(f"{RUN_NAME}:{TABLES[j][0]}" for j in JOBS)          # one base row per table
    assert all(row["WATERMARK_VALUE"] is None for row in audit.values())            # no watermark written


def test_context_service_resolves_each_tables_delta_slice_with_its_date(jd):
    run_jd(jd)
    resolved = dict(jd.services[0].source_dates)                                        # base table_id -> date
    assert resolved == {TABLES[j][0]: d for j, d in DATES.items()}
    # the shared service keeps the run's date: no table's date leaked into it
    assert jd.services[0]._process_date.strftime("%Y-%m-%d-%H-%M-%S") == max(DATES.values())
    assert len(jd.services) == 1                                                        # one pool, no new service


def test_dates_do_not_leak_between_threads(jd):
    base.REC.sleep = 0.05
    run_jd(jd, threads=4)
    assert len({s["thread"] for s in base.REC.seen.values()}) > 1
    assert {j: s["process_date"] for j, s in base.REC.seen.items()} == DATES
    assert dict(jd.services[0].source_dates) == {TABLES[j][0]: d for j, d in DATES.items()}


def test_preflight_checks_each_tables_own_slice(jd):
    run_jd(jd)
    expected = {uri(j, d) for j, d in DATES.items()} | {uri(j + "_DELTA", d) for j, d in DATES.items()}
    assert set(jd.listed) == expected


def test_existing_raw_slice_of_one_table_refuses_the_run(jd):
    job = JOBS[2]
    jd.slices[uri(job, DATES[job])] = [("part-00000-x.snappy.parquet", True), ("_SUCCESS", True)]
    with pytest.raises(jd.dist.BatchPreflightError, match="HR_OPERATING_UNITS.*already holds 1 data file"):
        run_jd(jd)
    assert jd.services[0].audit == {}
    assert base.REC.seen == {}


def test_slice_of_another_date_does_not_count(jd):
    other = "2026-11-01-00-00-00"                         # a RAW slice of a different night is irrelevant
    jd.slices[uri(JOBS[0], other)] = [("part-00000-x.snappy.parquet", True), ("_SUCCESS", True)]
    run_jd(jd)
    assert len(jd.services[0].audit) == 4


def test_failed_table_is_reported_and_batch_continues(jd):
    base.REC.fail.add(JOBS[1])
    with pytest.raises(RuntimeError, match="1 FAILED OR NOT STARTED TABLE"):
        run_jd(jd, threads=4)
    audit = jd.services[0].audit
    assert audit[f"{RUN_NAME}:{TABLES[JOBS[1]][0]}"]["RUN_STATUS"] == "ERROR"
    assert sum(r["RUN_STATUS"] == "SUCCESS" for r in audit.values()) == 3


@pytest.mark.parametrize("argv, message", [
    (["--job-dates", f"{JOBS[0]}={DATES[JOBS[0]]},{JOBS[0]}=2026-01-01-00-00-00", "--ingestion-version", "2.0.1",
      "--postprocess-only"], "appears twice"),
    (["--job-dates", f"{JOBS[0]}={DATES[JOBS[0]]}", "--ingestion-version", "2.0.1"], "needs --postprocess-only"),
    (["--job-dates", f"{JOBS[0]}={DATES[JOBS[0]]}", "--ingestion-version", "2.0.1", "--postprocess-only",
      "--process-date", DATES[JOBS[0]]], "not allowed"),
    (["--job-dates", f"{JOBS[0]}={DATES[JOBS[0]]}", "--ingestion-version", "2.0.1", "--postprocess-only",
      "--clean-failed-slice"], "cleanup modes"),
    (["--job-dates", f"{JOBS[0]}=2026-13-01", "--ingestion-version", "2.0.1", "--postprocess-only"], "invalid process date"),
    (["--job-dates", f"{JOBS[0]}_DELTA={DATES[JOBS[0]]}", "--ingestion-version", "2.0.1", "--postprocess-only"], "invalid"),
    (["--job-dates", f"{JOBS[0]}={DATES[JOBS[0]]}", "--postprocess-only"], "needs --ingestion-version"),
    (["--job-dates", f"{JOBS[0]}={DATES[JOBS[0]]}", "--ingestion-version", "2.0.1", "--postprocess-only",
      "--table-timeout-minutes", "30"], "never cancelled"),
    (["--jobs", JOBS[0], "--ingestion-version", "2.0.1", "--postprocess-only"], "--process-date is required"),
])
def test_argument_rules(jd, capsys, argv, message):
    with pytest.raises(SystemExit):
        jd.dist.parse_batch_arguments(argv)
    assert message in capsys.readouterr().err


def test_single_date_runs_are_unchanged(jd):
    """0.3.1 path (--jobs + --process-date) still gives every table the run's date and the shared service."""
    date = "2026-11-05-04-00-10"
    for job in JOBS[:2]:
        jd.slices[uri(job + "_DELTA", date)] = [("part-00000-a.snappy.parquet", True)]
    argv = ["--jobs", ",".join(JOBS[:2]), "--process-date", date, "--ingestion-version", base.INGESTION_VERSION,
            "--postprocess-only"]
    jd.dist.run_batch(argv, delta_job_loaders=jd.loaders, postprocess_job_loader=jd.post_loader)
    assert {s["process_date"] for s in base.REC.seen.values()} == {date}
    assert {d for _, d in jd.services[0].source_dates} == {date}
