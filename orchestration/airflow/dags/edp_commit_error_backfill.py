"""Commit-error sensor: re-makes a RAW slice that a Spark commit error lost in the nightly batch load.

The nightly EdpSpark batch loader (DI schedules, runner 0.3.0, pool edp-pool-batch01) is not changed. When Spark 3.5.0
aborts a table's commit ("Authorized committer ... failed" / "Unable to perform rename"), the table's RAW slice of that
night is lost while its _DELTA slice and watermark are fine. Two DAGs in this file repair that:

edp_commit_error_watch      CommitErrorSensor reads ETLUSER.EDP_JOB_AUDIT every 5 minutes (reschedule mode) for
                            commit-error rows of the batch runs (the per-table truth: a batch run can succeed while
                            one of its tables failed). Every new event (TABLE_ID, load_dt) starts one run of the DAG
                            below, with run id cebf__<TABLE_ID>__<load_dt>: an existing run id is skipped, so an event
                            is handled once. PROD: schedule @continuous (always watching); SIT: manual.
edp_commit_error_backfill   decide -> launch_1 -> wait_1 -> check_1 -> launch_2 -> wait_2 -> report.
                            launch_* call ETLUSER.AIRFLOW_LAUNCH_BACKFILL, which re-checks the event in the audit and
                            starts the backfill DI task (runner 0.3.2): it removes the leftovers of the aborted commit
                            from that one slice and re-makes it (postprocess only); for a _DELTA job it only removes
                            the leftovers. A second attempt runs only after a new commit error. report fails the run
                            when the slice was not re-made (the alert).

Mode: Airflow Variable edp_commit_error_backfill_mode = report (default: find and report, launch nothing) | act.
Database access: connection CONN_ID (user AIRFLOW_EDP, thin mode, wallet), as in the other DAGs.
"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta
from pathlib import Path

import pendulum

from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, BaseHook, BaseSensorOperator, PokeReturnValue, Variable
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

# Branch block: every DAG file carries it unchanged (README, "Creating a new DAG"). From the main
# working copy this is the scheduled DAG. From a feature-branch checkout /opt/airflow/branches/<b>/
# (vm-git branch) it gets its own DAG id <dag_id>__<b>, no schedule, and the branch's dbt checkout
# when there is one. A branch copy under the main DAG id would take the main DAG over.
_FILE = Path(__file__).resolve()
BRANCH = _FILE.parents[1].name if _FILE.parents[2] == Path("/opt/airflow/branches") else None
_DBT_BRANCH = Path("/opt/dbt/branches") / (BRANCH or "-")
DBT_PROJECT_DIR = str(_DBT_BRANCH) if BRANCH and _DBT_BRANCH.is_dir() else "/opt/dbt/dbt_edp"
DBT_ENV = {"DBT_PROJECT_DIR": DBT_PROJECT_DIR} if BRANCH else None   # dbt-run's default is main

# ---- environment: the only lines that differ between dags/ (SIT) and infra/prod/dags/ (PROD) ----
CONN_ID = "edp_prd_airflow"                                     # ENV
WATCH_SCHEDULE = "@continuous"                                  # ENV  SIT: manual; PROD: "@continuous"
ENVIRONMENT = "PROD"                                            # ENV
# ---------------------------------------------------------------------------------------------------

_SUFFIX = f"__{BRANCH}" if BRANCH else ""
WATCH_DAG_ID = "edp_commit_error_watch" + _SUFFIX
BACKFILL_DAG_ID = "edp_commit_error_backfill" + _SUFFIX
MODE_VARIABLE = "edp_commit_error_backfill_mode"
LOOKBACK_HOURS = 24          # events older than this are left to the morning sweep
GRACE_MINUTES = 3            # an aborting stage may still write for a moment after its ERROR row
POKE_SECONDS = 300
DWH_RETRY = (8, 45)          # local: the DWH retry run loads a slice re-made before it, with no catch-up

log = logging.getLogger(__name__)

# process date in a batch run's TASK_RUN_ID: <G>_BATCH_P2OF3_2026_11_11_03_00_13_<epoch ms>_<n>:<TABLE_ID>
_TASK_LOAD_DT = re.compile(r"_BATCH_P\d+OF\d+_(\d{4})_(\d\d)_(\d\d)_(\d\d)_(\d\d)_(\d\d)_\d{10,}_", re.IGNORECASE)
COMMIT_ERRORS = {"AUTHORIZED_COMMITTER": "Authorized committer", "RENAME": "Unable to perform rename"}
LAUNCH_ERRORS = {   # ORA- codes of AIRFLOW_LAUNCH_BACKFILL that end an event without a failure
    20913: "not backfillable (inactive row, full-load table or no cfg row): report only",
    20914: "already re-made by an earlier AUTOBF run",
}
DI_TERMINAL = {"SUCCESS", "ERROR", "TERMINATED"}

# Commit-error rows of the nightly batch runs in the window, minus events an AUTOBF run already re-made. The audit is
# local time; SYSDATE on ADB is UTC.
EVENTS_SQL = r"""
select a.table_id, c.project_id, c.schema_name, c.table_name, a.task_run_id,
       to_char(a.start_time, 'YYYY-MM-DD HH24:MI:SS') as started_at,
       case when a.error_message like '%Authorized committer%' then 'AUTHORIZED_COMMITTER' else 'RENAME' end as signature
  from etluser.edp_job_audit a
  join etluser.edp_job_registry c on c.table_id = a.table_id
 where a.run_status = 'ERROR'
   and (a.error_message like '%Authorized committer%' or a.error_message like '%Unable to perform rename%')
   and a.task_run_id like '%\_BATCH\_P%' escape '\'
   and a.start_time > cast(systimestamp at time zone 'Etc/GMT-1' as date) - :lookback_hours / 24
   and nvl(a.end_time, a.start_time) < cast(systimestamp at time zone 'Etc/GMT-1' as date) - :grace_minutes / 1440
   and not exists (
       select 1 from etluser.edp_job_audit b
        where b.table_id = a.table_id
          and b.run_status = 'SUCCESS'
          and b.task_run_id like 'AUTOBF\_' || a.table_id || '\_'
              || replace(regexp_substr(a.task_run_id, '_(\d{4}_\d\d_\d\d_\d\d_\d\d_\d\d)_\d{10,}_', 1, 1, null, 1), '_')
              || '\_%' escape '\')
 order by a.start_time
"""

# The audit row of one backfill attempt: TASK_RUN_ID = <Data Flow run name>:<TABLE_ID>, and the Data Flow run name
# starts with the DI task-run name (upper case).
ATTEMPT_SQL = r"""
select max(run_status) keep (dense_rank last order by start_time) as run_status,
       max(substr(error_message, 1, 2000)) keep (dense_rank last order by start_time) as error_message
  from etluser.edp_job_audit
 where table_id = :table_id
   and task_run_id like :run_name || '\_%' escape '\'
"""


# ---- pure helpers (unit-tested without Airflow) --------------------------------------------------------------------

def load_dt_from_task_run_id(task_run_id: str | None) -> str | None:
    m = _TASK_LOAD_DT.search(task_run_id or "")
    return "-".join(m.groups()) if m else None


def run_id_for(table_id: int, load_dt: str) -> str:
    return f"cebf__{table_id}__{load_dt}"


def events_from_rows(rows: list[tuple]) -> list[dict]:
    """Audit rows (EVENTS_SQL columns) -> one event per (TABLE_ID, load_dt), oldest first; rows without a process date
    in their TASK_RUN_ID are dropped (not a batch run)."""
    events: dict[tuple, dict] = {}
    for table_id, project_id, schema_name, table_name, task_run_id, started_at, signature in rows:
        load_dt = load_dt_from_task_run_id(task_run_id)
        if load_dt is None:
            log.warning("no process date in %s (TABLE_ID %s): skipped", task_run_id, table_id)
            continue
        key = (int(table_id), load_dt)
        events.setdefault(key, {
            "table_id": int(table_id),
            "job": f"{project_id}.{schema_name}.{table_name}",
            "is_delta": table_name.upper().endswith("_DELTA"),
            "load_dt": load_dt,
            "signature": signature,
            "task_run_id": task_run_id,
            "error_at": started_at,
            "run_id": run_id_for(int(table_id), load_dt),
        })
    return list(events.values())


def trigger_kwargs(event: dict) -> dict:
    return {"trigger_run_id": event["run_id"], "conf": event}


def is_commit_error(message: str | None) -> bool:
    return any(text in (message or "") for text in COMMIT_ERRORS.values())


def attempt_outcome(di_status: str | None, audit_status: str | None, audit_error: str | None, mode: str) -> str:
    """SUCCESS | RETRY (a new commit error: clean + re-make once more) | FAILED, for a finished DI task run."""
    if di_status == "SUCCESS" and (mode == "CLEAN_ONLY" or audit_status in ("SUCCESS", None)):
        return "SUCCESS"      # None in BACKFILL mode: the slice was already complete, so the runner started no table
    if is_commit_error(audit_error):
        return "RETRY"
    return "FAILED"


def before_dwh_retry(load_dt: str, finished: datetime) -> bool:
    """A slice re-made before 08:45 local of the night's morning is loaded by the normal DWH retry run."""
    night = datetime.strptime(load_dt, "%Y-%m-%d-%H-%M-%S")
    morning = night.date() + timedelta(days=1 if night.hour >= 12 else 0)
    return finished <= datetime(morning.year, morning.month, morning.day, *DWH_RETRY)


def ora_code(exc: Exception) -> int | None:
    m = re.search(r"ORA-(\d{5})", str(exc))
    return int(m.group(1)) if m else None


# ---- database ------------------------------------------------------------------------------------------------------

def _connect():
    """python-oracledb thin mode with Airflow's own wallet (/opt/airflow/wallet). The Oracle provider's connection
    does not pass wallet settings, so they come from the connection's Extra (dsn, config_dir, wallet_location,
    wallet_password)."""
    import oracledb

    conn = BaseHook.get_connection(CONN_ID)
    extra = conn.extra_dejson
    return oracledb.connect(
        user=conn.login,
        password=conn.password,
        dsn=extra["dsn"],
        config_dir=extra["config_dir"],
        wallet_location=extra["wallet_location"],
        wallet_password=extra["wallet_password"],
    )


def find_events() -> list[dict]:
    with _connect() as db, db.cursor() as cur:
        cur.execute(EVENTS_SQL, lookback_hours=LOOKBACK_HOURS, grace_minutes=GRACE_MINUTES)
        return events_from_rows(cur.fetchall())


def _local_now() -> datetime:
    return pendulum.now("Etc/GMT-1").naive()


# ---- DAG 1: the sensor -----------------------------------------------------------------------------------------------

class CommitErrorSensor(BaseSensorOperator):
    """Done when the audit holds a commit-error event that has no run of the backfill DAG yet; its XCom is the list
    of those events. One query per poke; reschedule mode frees the worker slot between pokes."""

    def __init__(self, *, backfill_dag_id: str, **kwargs):
        super().__init__(**kwargs)
        self.backfill_dag_id = backfill_dag_id

    def poke(self, context) -> PokeReturnValue:
        events = find_events()
        ti = context["ti"]
        new = [e for e in events if ti.get_dr_count(dag_id=self.backfill_dag_id, run_ids=[e["run_id"]]) == 0]
        log.info("%s commit-error event(s) in the last %s h, %s without a backfill run: %s", len(events),
                 LOOKBACK_HOURS, len(new), [(e["table_id"], e["load_dt"], e["job"]) for e in new])
        return PokeReturnValue(is_done=bool(new), xcom_value=new)


# ---- DAG 2: one event --------------------------------------------------------------------------------------------------

def decide(dag_run=None) -> dict:
    event = dict(dag_run.conf or {})
    missing = [k for k in ("table_id", "load_dt", "job") if k not in event]
    if missing:
        raise AirflowFailException(f"run conf misses {missing}; this DAG is started by {WATCH_DAG_ID}")
    mode = Variable.get(MODE_VARIABLE, default="report").strip().lower()
    if mode not in ("report", "act"):
        raise AirflowFailException(f"Variable {MODE_VARIABLE} must be report or act, not {mode!r}")
    log.info("%s event %s %s (%s, %s): mode %s", ENVIRONMENT, event["table_id"], event["load_dt"], event["job"],
             event.get("signature"), mode)
    return {**event, "mode": mode}


def launch(attempt: int, ti=None) -> dict:
    event = ti.xcom_pull(task_ids="decide")
    if event["mode"] != "act":
        raise AirflowSkipException("report mode: nothing launched")
    import oracledb

    with _connect() as db, db.cursor() as cur:
        run_name, key, mode = cur.var(str), cur.var(str), cur.var(str)
        try:
            cur.callproc("ETLUSER.AIRFLOW_LAUNCH_BACKFILL",
                         [event["table_id"], event["load_dt"], attempt, run_name, key, mode])
        except oracledb.DatabaseError as e:
            code = ora_code(e)
            if code in LAUNCH_ERRORS:
                ti.xcom_push(key="ended", value=f"ORA-{code}: {LAUNCH_ERRORS[code]}")
                raise AirflowSkipException(f"ORA-{code}: {LAUNCH_ERRORS[code]}") from e
            raise
    launched = {"attempt": attempt, "run_name": run_name.getvalue(), "task_run_key": key.getvalue(),
                "mode": mode.getvalue(), "launched_at": _local_now().isoformat(sep=" ", timespec="seconds")}
    log.info("launched %s", launched)
    return launched


def backfill_finished(attempt: int, ti=None):
    launched = ti.xcom_pull(task_ids=f"launch_{attempt}")
    event = ti.xcom_pull(task_ids="decide")
    with _connect() as db, db.cursor() as cur:
        status, name, error = cur.var(str), cur.var(str), cur.var(str)
        cur.callproc("ETLUSER.AIRFLOW_BACKFILL_STATUS", [launched["task_run_key"], status, name, error])
        cur.execute(ATTEMPT_SQL, table_id=event["table_id"], run_name=launched["run_name"].upper())
        audit_status, audit_error = cur.fetchone() or (None, None)
    log.info("%s: DI %s, audit %s", launched["run_name"], status.getvalue(), audit_status)
    if status.getvalue() not in DI_TERMINAL:
        return False
    outcome = attempt_outcome(status.getvalue(), audit_status, audit_error, launched["mode"])
    return PokeReturnValue(is_done=True, xcom_value={
        **launched, "di_status": status.getvalue(), "di_error": error.getvalue(), "audit_status": audit_status,
        "audit_error": (audit_error or "")[:500], "outcome": outcome,
        "finished_at": _local_now().isoformat(sep=" ", timespec="seconds")})


def check_first(ti=None) -> str:
    first = ti.xcom_pull(task_ids="wait_1") or {}
    return "launch_2" if first.get("outcome") == "RETRY" else "report"


def report(ti=None) -> None:
    # Runs whatever happened before (trigger_rule all_done) and is the DAG's only leaf, so it must fail whenever the
    # slice was not re-made; otherwise the run shows green.
    event = ti.xcom_pull(task_ids="decide") or {}
    attempts = [a for a in (ti.xcom_pull(task_ids="wait_1"), ti.xcom_pull(task_ids="wait_2")) if a]
    ended = ti.xcom_pull(task_ids="launch_1", key="ended") or ti.xcom_pull(task_ids="launch_2", key="ended")
    last = attempts[-1] if attempts else {}
    line = {"env": ENVIRONMENT, "table_id": event.get("table_id"), "job": event.get("job"),
            "load_dt": event.get("load_dt"), "signature": event.get("signature"), "mode": event.get("mode"),
            "attempts": [{k: a.get(k) for k in ("run_name", "di_status", "audit_status", "outcome", "finished_at")}
                         for a in attempts], "ended": ended}
    if last.get("outcome") == "SUCCESS":
        line["before_dwh_retry"] = before_dwh_retry(event["load_dt"], datetime.fromisoformat(last["finished_at"]))
    log.info("COMMIT-ERROR BACKFILL REPORT %s", line)
    if not event:
        raise AirflowFailException("no event: decide failed")
    if event.get("mode") == "report" or ended or last.get("outcome") == "SUCCESS":
        return
    raise AirflowFailException(f"slice NOT re-made: {line}")


# ---- DAGs ----------------------------------------------------------------------------------------------------------

with DAG(
    dag_id=WATCH_DAG_ID,
    description="Watches the batch-load audit for Spark commit errors and starts one backfill per event",
    start_date=pendulum.datetime(2026, 11, 1, tz="Etc/GMT-1"),
    schedule=None if BRANCH else WATCH_SCHEDULE,
    catchup=False,
    max_active_runs=1,      # @continuous needs it; also keeps one watcher at a time
    default_args={"retries": 0},
    tags=["edp", "commit_error"] + (["branch"] if BRANCH else []),
):
    sensor = CommitErrorSensor(
        task_id="find_commit_errors",
        backfill_dag_id=BACKFILL_DAG_ID,
        mode="reschedule",
        poke_interval=POKE_SECONDS,
        timeout=6 * 60 * 60,        # then the run ends skipped and the next continuous run starts
        soft_fail=True,
    )
    TriggerDagRunOperator.partial(
        task_id="start_backfill",
        trigger_dag_id=BACKFILL_DAG_ID,
        skip_when_already_exists=True,
        wait_for_completion=False,
    ).expand_kwargs(sensor.output.map(trigger_kwargs))

with DAG(
    dag_id=BACKFILL_DAG_ID,
    description="Re-makes one RAW slice lost to a Spark commit error (runner 0.3.2), or only cleans a _DELTA slice",
    start_date=pendulum.datetime(2026, 11, 1, tz="Etc/GMT-1"),
    schedule=None,          # started by the watcher only
    catchup=False,
    max_active_runs=2,      # at most two backfills on edp-pool-batch01 at once
    default_args={"retries": 0},     # a retry of a launch would start a second backfill
    tags=["edp", "commit_error"] + (["branch"] if BRANCH else []),
):
    decide_t = PythonOperator(task_id="decide", python_callable=decide)
    tasks = {}
    for n in (1, 2):
        tasks[f"launch_{n}"] = PythonOperator(task_id=f"launch_{n}", python_callable=launch, op_kwargs={"attempt": n},
                                              execution_timeout=timedelta(minutes=10))
        tasks[f"wait_{n}"] = PythonSensor(task_id=f"wait_{n}", python_callable=backfill_finished,
                                          op_kwargs={"attempt": n}, mode="reschedule", poke_interval=POKE_SECONDS,
                                          timeout=3 * 60 * 60)
    check_t = BranchPythonOperator(task_id="check_1", python_callable=check_first)
    report_t = PythonOperator(task_id="report", python_callable=report, trigger_rule="all_done")
    decide_t >> tasks["launch_1"] >> tasks["wait_1"] >> check_t
    check_t >> tasks["launch_2"] >> tasks["wait_2"] >> report_t
    check_t >> report_t
