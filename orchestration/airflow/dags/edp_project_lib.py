"""Shared code of the EDP project DAGs (one DAG per migrated PROJECT_ID; the DAG files hold only parameters and wiring).

Flat module next to the DAG files, because infra/prod/setup_prod_vm.sh (phase dags) installs only top-level *.py files.
dags/ (SIT) and infra/prod/dags/ (PROD) hold the same file; only the lines marked # ENV differ
(tests/test_project_dags.py checks that).

Contents
  database      python-oracledb thin mode with Airflow's own wallet (connection Extra), DB_NAME guard
  PROJECTS      one ProjectConfig per PROJECT_ID (schedule, timeouts, levels, dbt selector)
  ingestion     mode from ETLUSER.EDP_DWH_OWNER, launch of the batch group, per-table outcome sensor
  DWH scripts   the project's base/dim scripts, one MERGE through ETLUSER.RUN_MERGE_WITH_DEPS, legacy pass states
  build_project_dag()  the one DAG shape every project uses
Pure decisions (outcome, MERGE selection, report) are in edp_project_logic.py, unit-tested without Airflow.
Nothing here touches the database at parse time (Airflow best practice: top-level code builds operators only).

    prepare -> [wait_source] -> launch_ingestion -> wait_ingestion -> select_merges -> targets_l0 -> merge_l0[*] ...
            -> [dbt_build] -> wait_legacy -> report

prepare           DB_NAME check; mode from ETLUSER.EDP_DWH_OWNER: 'own' (Airflow launches and merges) or 'shadow'
                  (no row, or the table does not exist yet)
wait_source       only for projects with source_ready (a source rebuilt in place every night): own mode waits until
                  the source has today's snapshot, enough rows and has stopped writing (edp_source_probe.py, run with
                  the /opt/realtime Python); after slot + max_wait it launches anyway. shadow: passes at once
launch_ingestion  own, launch "di": ETLUSER.AIRFLOW_LAUNCH_GROUP (one DI task run per batch part, no per-table route);
                  own, launch "dataflow": ETLUSER.AIRFLOW_BATCH_PARTS (same guards and part arguments), then one Data
                  Flow run per part submitted from here, without OCI Data Integration;
                  0 retries either way: a retry would ingest twice. shadow: launches nothing, the DI schedule of the
                  group still does, and the DAG senses that run
wait_ingestion    per-table outcome from EDP_JOB_AUDIT since the launch (reschedule mode, deadline from the config);
                  with direct Data Flow runs it also ends as soon as every run has ended (a failed part shows at once)
select_merges     scripts whose RAW source LOADED tonight and whose in-project upstreams run too, per dependency level;
                  shadow: everything is computed, nothing is handed to the merge tasks
targets_l<k>      the targets of level k as the task's return value (Airflow maps only over return values)
merge_l<k>        one mapped task per MERGE (map index = target table), through ETLUSER.RUN_MERGE_WITH_DEPS
dbt_build         only once the project has dbt models (step 7): builds them after the legacy MERGEs
wait_legacy       shadow, or own with merges "legacy": waits until the 04:00 / 08:45 passes have handled the project's
                  scripts (or 12:30)
report            always runs; fails the DAG run when anything is missing, failed or skipped (own) or when the plan
                  differs from what the 04:00 pass ran (shadow, or merges "legacy"); on success it emits Asset
                  edp_base_<project>

merges "legacy": Airflow owns the ingestion launch only; the 04:00 / 08:45 passes keep running the project's MERGEs.
The DAG computes and checks the plan as in shadow mode. merges "switch" (core cluster): "airflow" or "legacy" as the
Airflow Variable edp_core_merges says at run time (default legacy), so the switch and its rollback need no deploy.

Upstreams of other projects (core cluster): a target whose DEPENDENT_TO names a table another project loads waits in its
merge task until that table has a SUCCESS MERGE tonight (retry every 10 min; fails when the upstream failed tonight or at
08:30 local). notifyJob: after every MERGE the runner ran (SUCCESS or ERROR, not after a refusal) the merge task posts
{"jobName": <target>, "value": "0"} to the notifyJob service, as the OLD-LOAD pipeline did; that call starts
the hard-delete flow. Airflow Variable edp_dwh_notify = on / off (default off).
"""
from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Asset, BaseHook, BaseSensorOperator, PokeReturnValue
from airflow.sdk.exceptions import AirflowFailException

import edp_project_logic as logic

log = logging.getLogger(__name__)

# ---- environment: the only lines that differ between dags/ (SIT) and infra/prod/dags/ (PROD) ----
CONN_ID = "edp_prd_airflow"                                     # ENV
DB_NAME = "EXAMPLEDB_EDPPROD"                             # ENV
ENVIRONMENT = "PROD"                                            # ENV
# Batch runner on Data Flow (launch = "dataflow"): the application the DI batch
# task starts as well. None = direct launch not set up in this environment.
DF_APPLICATION_ID = "ocid1.dataflowapplication.oc1.eu-frankfurt-1.exampleuniqueid"  # ENV
DF_COMPARTMENT_ID = "ocid1.compartment.oc1..exampleuniqueid"  # ENV
# Service called after each MERGE (starts the hard-delete flow). None = never called.
NOTIFY_URL = "http://10.0.0.12:8080/notifyJob/"              # ENV
# ---------------------------------------------------------------------------------------------------

LOCAL = "Etc/GMT-1"
SHADOW_LEAD = timedelta(minutes=10)     # shadow: audit rows count from 10 min before the slot (the DI launcher's start)
LEGACY_END = (12, 30)                   # local: the 04:00 pass ends ~11:50, the 08:45 retry ~11:15

# Run settings of the DI batch task (the launcher passes only SPARK_SUBMIT_ARGS, so its defaults apply):
# driver E5.Flex 1 OCPU / 16 GB, executors E5.Flex 2 OCPU / 64 GB, 3 executors, dynamic allocation 3..9, and this
# Spark configuration (it replaces the application's). Logs bucket, private endpoint and script come from the
# application; the pool is read from it at launch.
DF_SHAPE = "VM.Standard.E5.Flex"
DF_DRIVER = (1, 16)
DF_EXECUTOR = (2, 64)
DF_EXECUTORS = 3
DF_CONFIGURATION = {
    "spark.files": "oci://dataflow-scripts@examplens/prod/resources/edp-default-properties.json",
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.shuffleTracking.enabled": "true",
    "spark.dynamicAllocation.minExecutors": "3",
    "spark.dynamicAllocation.maxExecutors": "9",
    "spark.dynamicAllocation.executorIdleTimeout": "60",
    "spark.dynamicAllocation.schedulerBacklogTimeout": "60",
    "spark.dynamicAllocation.sustainedSchedulerBacklogTimeout": "60",
    "spark.dataflow.dynamicAllocation.quotaPolicy": "min",
    "spark.dataflow.acquireQuotaTimeout": "1h",
    "dataflow.auth": "resource_principal",
    "spark.sql.parquet.int96RebaseModeInRead": "CORRECTED",
    "spark.sql.parquet.int96RebaseModeInWrite": "LEGACY",
    "spark.sql.parquet.datetimeRebaseModeInRead": "CORRECTED",
    "spark.sql.parquet.datetimeRebaseModeInWrite": "LEGACY",
    "spark.oracle.deltalake.version": "none",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.oracle.datasource.enabled": "true",
    "spark.sql.shuffle.partitions": "200",
    "spark.default.parallelism": "200",
    "spark.scheduler.mode": "FAIR",
    "spark.executor.extraJavaOptions": "-XX:+IgnoreUnrecognizedVMOptions -XX:-UseJVMCICompiler -XX:+EagerJVMCI "
                                       "-Doracle.net.keepAlive=true -Doracle.net.TCP_KEEPIDLE=300 "
                                       "-Doracle.net.TCP_KEEPINTERVAL=60 -Doracle.net.TCP_KEEPCOUNT=5",
}
LAUNCHES = ("di", "dataflow")
MERGES = ("airflow", "legacy", "switch")
NOTIFY_VAR = "edp_dwh_notify"       # Airflow Variable: "on" posts notifyJob after each MERGE; anything else: off
CORE_MERGES_VAR = "edp_core_merges"     # Airflow Variable for merges="switch": "airflow" or "legacy" (default legacy)
NOTIFY_TRIES = (0, 30, 60, 120)       # seconds to wait before each try; DI's own circuit breaker refused bursts
NOTIFY_TIMEOUT = 60                   # seconds per call
TONIGHT_FROM = (20, 0)                  # local, day before the slot: "tonight" starts (the 04:00 pass's RAW window)
WAIT_UNTIL = (8, 30)                    # local: a target still waiting for an upstream of another project fails


# ---- projects --------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class ProjectConfig:
    """schedule           the batch group's slot (local time), from the group's DI schedule; taken over at takeover
    ingestion_timeout  longest measured night of the group + margin; after it the sensor stops waiting and the report
                       lists what is still RUNNING or MISSING
    merge_levels       dependency depth inside the project (DEPENDENT_TO), from the dependency map of step 2
    dbt_selector       None until the project has dbt models (step 7); then the selector that builds them
    merge_pool         Airflow pool of the MERGE tasks (default_pool until a edp_dwh pool exists)
    merge_parallel     MERGEs of one project that run at the same time (the rest wait for a free slot)
    launch             "di": AIRFLOW_LAUNCH_GROUP creates the DI task runs; "dataflow": the DAG submits the Data Flow
                       runs itself (needs the oci package in Airflow's venv and the VM's Data Flow policy)
    source_ready       None, or a logic.SourceReady: wait for a source that is rebuilt in place before launching
    merges             "airflow": in own mode the DAG runs the MERGEs; "legacy": the 04:00 / 08:45 passes run them and
                       the DAG only checks them; "switch": the Airflow Variable edp_core_merges decides at run time"""
    project_id: str
    schedule: str
    ingestion_timeout: timedelta
    merge_levels: int = 1
    dbt_selector: str | None = None
    merge_pool: str = "default_pool"
    merge_parallel: int = 4
    launch: str = "di"
    owner: str = "data-platform"
    source_ready: logic.SourceReady | None = None
    merges: str = "airflow"

    def __post_init__(self):
        if self.launch not in LAUNCHES:
            raise ValueError(f"{self.project_id}: launch {self.launch!r} not in {LAUNCHES}")
        if self.merges not in MERGES:
            raise ValueError(f"{self.project_id}: merges {self.merges!r} not in {MERGES}")

    @property
    def airflow_merges(self) -> bool:
        """Read at run time (never at parse time): for merges="switch" it follows the Airflow Variable."""
        if self.merges == "switch":
            return variable(CORE_MERGES_VAR, "legacy").strip().lower() == "airflow"
        return self.merges == "airflow"

    @property
    def slug(self) -> str:
        """DAG id / branch part: lower case, ':' -> '_' (git and Airflow ids do not take ':')."""
        return self.project_id.lower().replace(":", "_")


def _project(project_id: str, schedule: str, hours: int = 2, launch: str = "di",
             source_ready: logic.SourceReady | None = None, levels: int = 1, merges: str = "airflow") -> ProjectConfig:
    return ProjectConfig(project_id=project_id, schedule=schedule, ingestion_timeout=timedelta(hours=hours), launch=launch,
                         source_ready=source_ready, merge_levels=levels, merges=merges)


# CORE.ACCOUNT_AGING is emptied and refilled every night, branch by branch, at a varying time. Reference = the
# snapshot its MERGE script loaded last; 0.8 = that script's own guard.
AGING_SOURCE = logic.SourceReady(system="CORE", table="CORE.ACCOUNT_AGING", day_column="AGING_DATE",
                                 write_columns=("CREATION_DATE", "LAST_UPDATE_DATE"),
                                 base_table="BASE_UNITC.BASE_ACCOUNT_AGING")


# schedule = the slot of the group's DI schedule TASK_<project>_BATCH (local; not always the time in the name).
# Every project here is self-contained: no MERGE script reads a table another project loads, and no script depends on
# another script of its own project (merge_levels 1).
# hours = ingestion timeout: 2 h, 3 h for the groups whose nights run over an hour.
PROJECTS = {p.project_id: p for p in (
    # Pilot: first project owned by Airflow.
    _project("DAILY_03", "0 3 * * *"),
    # Batch A: self-contained projects.
    _project("DAILY_00:30", "30 0 * * *"),
    _project("DAILY_00:30_V2", "30 0 * * *"),
    _project("DAILY_00_B", "0 0 * * *", 3),
    _project("DAILY_01_B", "0 1 * * *", 3),
    _project("DAILY_02:00_V2", "0 2 * * *"),
    _project("DAILY_02_B", "0 2 * * *"),
    _project("DAILY_03:30", "30 3 * * *"),
    _project("DAILY_04", "0 4 * * *"),
    _project("DAILY_04:30", "30 4 * * *"),
    _project("DAILY_04:30_B", "30 4 * * *", source_ready=AGING_SOURCE),
    _project("DAILY_05", "30 4 * * *"),
    _project("DAILY_05:30", "30 3 * * *"),
    _project("DAILY_06", "0 3 * * *"),
    # Batch B: the core cluster. Its scripts read tables of each other's projects, so their merge tasks wait per table
    # for upstreams of other projects. merges="switch": Airflow Variable edp_core_merges = airflow runs them here,
    # legacy leaves them to the 04:00 pass (rollback without a deploy). levels = in-project depth.
    _project("DAILY_04_C", "0 3 * * *", 3),
    _project("DAILY_00", "0 0 * * *", 3, levels=4, merges="switch"),
    _project("DAILY_00:00_V2", "0 0 * * *", 3, levels=5, merges="switch"),
    _project("DAILY_01", "0 1 * * *", levels=4, merges="switch"),
    _project("DAILY_01:00_V2", "0 1 * * *", merges="switch"),
    _project("DAILY_02", "0 2 * * *", 3, merges="switch"),
    _project("DAILY_20:00", "30 0 * * *", 3, levels=2, merges="switch"),
    _project("DAILY_08_T", "0 8 * * *"),            # ingestion only, no script
    # Weekly group: full extracts of closed years (one _DELTA/RAW pair per year, no incremental column). Ingestion only.
    _project("WEEKLY_SAT_B", "0 22 * * 6"),
)}


def variable(key: str, default: str) -> str:
    """Airflow Variable at run time; the default when it is not set or cannot be read."""
    from airflow.sdk import Variable

    try:
        value = Variable.get(key, default=default)
    except Exception:  # noqa: BLE001 - a missing Variable never breaks a run
        log.warning("Variable %s not readable: using %r", key, default)
        return default
    return default if value is None else str(value)


# ---- database --------------------------------------------------------------------------------------------------------

@contextmanager
def connect(action: str = "project"):
    """Yields a cursor on a connection that is proven to be on DB_NAME. The Oracle provider's connection does not pass
    wallet settings, so they come from the connection's Extra (dsn, config_dir, wallet_location, wallet_password)."""
    import oracledb

    conn = BaseHook.get_connection(CONN_ID)
    extra = conn.extra_dejson
    with oracledb.connect(user=conn.login, password=conn.password, dsn=extra["dsn"], config_dir=extra["config_dir"],
                          wallet_location=extra["wallet_location"], wallet_password=extra["wallet_password"]) as db:
        db.module, db.action = "edp_project", action
        with db.cursor() as cur:
            cur.execute("select sys_context('USERENV', 'DB_NAME') from dual")
            found = cur.fetchone()[0]
            if found != DB_NAME:
                raise RuntimeError(f"{CONN_ID} points at {found}, not the {ENVIRONMENT} database {DB_NAME}")
            yield cur


def ora_code(exc: Exception) -> int | None:
    m = re.search(r"ORA-(\d{5})", str(exc))
    return int(m.group(1)) if m else None


# ---- ingestion -------------------------------------------------------------------------------------------------------
# Launch: ETLUSER.AIRFLOW_LAUNCH_GROUP (infra/prod/db/project_dags/09_*.sql) creates one DI task run per part of the
# group's batch task (EDP_BATCH_GROUP_CFG), as the old launcher's BATCH branch did, but never falls back to the old
# per-table DI route (DI apps EDPSPARK / EDPSPARK-1.0): every table stays in the batch.
# It refuses a project that is not owned by Airflow in ETLUSER.EDP_DWH_OWNER, a project that is not on the batch route
# and a project with a job RUNNING, so a retry or a double trigger cannot ingest twice.
# Outcome: the audit is the per-table truth (a batch run can succeed while one of its tables failed), so the sensor
# reads EDP_JOB_AUDIT, not the DI task-run status. Audit times are local time; SYSDATE on ADB is UTC.

TABLES_SQL = """
select table_id, schema_name, table_name
  from etluser.edp_job_registry
 where project_id = :project_id and table_type = 'INGESTION' and upper(is_active) = 'Y'
"""

# Latest audit row per table of the project, started at or after the launch (local time, as the audit stores it).
AUDIT_SQL = """
select table_id, max(run_status) keep (dense_rank last order by start_time) as run_status
  from etluser.edp_job_audit
 where table_name like :project_id || '.%'
   and start_time >= to_date(:since, 'YYYY-MM-DD HH24:MI:SS')
 group by table_id
"""

OWNER_SQL = "select owner from etluser.edp_dwh_owner where project_id = :project_id"


def ownership(project_id: str) -> str:
    """'own' when the project is listed for AIRFLOW in the owner table (the DAG launches and merges),
    'shadow' otherwise (the DAG senses the DI-scheduled run, computes, runs nothing). A missing owner table
    (ORA-00942) is shadow too: shadow never writes."""
    with connect("prepare") as cur:
        try:
            cur.execute(OWNER_SQL, project_id=project_id)
        except Exception as exc:  # noqa: BLE001 - only ORA-00942 is expected here
            if ora_code(exc) != 942:
                raise
            log.warning("ETLUSER.EDP_DWH_OWNER not readable (ORA-00942): shadow")
            return "shadow"
        row = cur.fetchone()
    return "own" if row and (row[0] or "").upper() == "AIRFLOW" else "shadow"


def launch_group(project_id: str) -> str:
    """Starts tonight's ingestion of the project; returns the launch time (local, database clock)."""
    with connect("launch_ingestion") as cur:
        launched_at = cur.var(str)
        cur.callproc("ETLUSER.AIRFLOW_LAUNCH_GROUP", [project_id, launched_at])
        return launched_at.getvalue()


def batch_parts(project_id: str) -> tuple[str, list[tuple[str, list[str]]]]:
    """Guards and part arguments of tonight's batch run (ETLUSER.AIRFLOW_BATCH_PARTS); submits nothing."""
    import json

    import oracledb

    with connect("launch_ingestion") as cur:
        launched_at, parts = cur.var(str), cur.var(oracledb.DB_TYPE_CLOB)
        cur.callproc("ETLUSER.AIRFLOW_BATCH_PARTS", [project_id, launched_at, parts])
        return launched_at.getvalue(), logic.batch_parts(json.loads(parts.getvalue().read()))


def dataflow_client():
    """Data Flow client signed by the VM's instance principal (dynamic group dg-example-vms); no key on the VM."""
    import oci

    signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
    return oci, oci.data_flow.DataFlowClient(config={}, signer=signer)


def launch_dataflow(project_id: str, dag_id: str) -> tuple[str, list[str]]:
    """One Data Flow run per part, with the settings of the DI batch task. Returns (launch time, run OCIDs).
    A failure after the first submitted part is raised and never retried: the submitted parts already ingest."""
    if not DF_APPLICATION_ID or not DF_COMPARTMENT_ID:
        raise AirflowFailException(f"direct Data Flow launch is not set up in {ENVIRONMENT}: use launch='di'")
    since, parts = batch_parts(project_id)
    oci, df = dataflow_client()
    app = df.get_application(DF_APPLICATION_ID).data
    m = oci.data_flow.models
    runs = []
    for name, args in parts:
        details = m.CreateRunDetails(
            application_id=DF_APPLICATION_ID, compartment_id=DF_COMPARTMENT_ID, display_name=name, arguments=args,
            configuration=DF_CONFIGURATION, pool_id=app.pool_id,
            driver_shape=DF_SHAPE, driver_shape_config=m.ShapeConfig(ocpus=DF_DRIVER[0], memory_in_gbs=DF_DRIVER[1]),
            executor_shape=DF_SHAPE,
            executor_shape_config=m.ShapeConfig(ocpus=DF_EXECUTOR[0], memory_in_gbs=DF_EXECUTOR[1]),
            num_executors=DF_EXECUTORS,
            freeform_tags={"launched_by": "airflow", "dag_id": dag_id, "project_id": project_id})
        # the retry token makes the SDK's own HTTP retries idempotent: one run per part, never two
        run = df.create_run(details, opc_retry_token=re.sub(r"[^A-Za-z0-9_-]", "_", name)[:64]).data
        runs.append(run.id)
        log.info("%s submitted: %s (%s)", name, run.id, run.lifecycle_state)
    return since, runs


def dataflow_states(run_ids: list[str]) -> dict[str, str]:
    _, df = dataflow_client()
    return {r: df.get_run(r).data.lifecycle_state for r in run_ids}


def read_outcome(project_id: str, since: str) -> dict[str, str]:
    with connect("wait_ingestion") as cur:
        cur.execute(TABLES_SQL, project_id=project_id)
        tables = cur.fetchall()
        cur.execute(AUDIT_SQL, project_id=project_id, since=since)
        rows = cur.fetchall()
    return logic.classify_ingestion(tables, rows)


class IngestionOutcomeSensor(BaseSensorOperator):
    """Done when every active table of the project has a finished audit row since `since`, or when `deadline` (local)
    has passed: then it ends anyway with the tables still RUNNING / MISSING, so the MERGEs of the loaded tables run and
    the report names the rest. Reschedule mode frees the worker slot between pokes; one query pair per poke."""

    template_fields = ("since", "deadline")

    def __init__(self, *, project_id: str, since: str, deadline: str, **kwargs):
        super().__init__(**kwargs)
        self.project_id, self.since, self.deadline = project_id, since, deadline

    def poke(self, context) -> PokeReturnValue:
        outcome = read_outcome(self.project_id, self.since)
        counts = {s: sum(1 for v in outcome.values() if v == s) for s in set(outcome.values())}
        log.info("%s since %s: %s tables %s", self.project_id, self.since, len(outcome), counts)
        if not outcome:
            raise RuntimeError(f"{self.project_id} has no active INGESTION rows")
        over = pendulum.now(LOCAL).naive() >= datetime.fromisoformat(self.deadline)
        run_ids = (context["ti"].xcom_pull(task_ids="launch_ingestion") or {}).get("runs") or []
        ended = False
        if run_ids and not logic.ingestion_finished(outcome):
            states = dataflow_states(run_ids)
            log.info("Data Flow runs: %s", states)
            ended = logic.runs_over(states)
        if logic.ingestion_finished(outcome) or over or ended:
            if not logic.ingestion_finished(outcome):
                log.warning("stopped waiting (deadline %s passed: %s, every Data Flow run ended: %s): %s",
                            self.deadline, over, ended,
                            {t: s for t, s in outcome.items() if s not in (logic.LOADED, logic.FAILED)})
            return PokeReturnValue(is_done=True, xcom_value=outcome)
        return PokeReturnValue(is_done=False)


# ---- DWH scripts -----------------------------------------------------------------------------------------------------
# Membership: a base/dim script belongs to the project whose active INGESTION row is its RAW_SOURCE (the match the
# 04:00 pass makes). Parked scripts (RAW_SOURCE 'PARKED...') and fact/MV scripts are left out.
# Run: ETLUSER.RUN_MERGE_WITH_DEPS with p_downstream 'N': the runner refuses a target whose
# upstream is stale or busy (ORA-20901), runs it through RUN_MERGE_SCRIPT and writes EDP_MERGE_AUDIT
# (RUN_ID < 0, TASK_NAME RUN_MERGE_WITH_DEPS). The SQL of the script is not changed.

SCRIPTS_SQL = """
select d.script_id, d.target_table, d.raw_source, d.dependent_to, d.run_order
  from etluser.edp_merge_registry d
  join etluser.edp_job_registry c
    on upper(trim(d.raw_source)) = upper(c.schema_name || '.' || c.table_name)
 where c.project_id = :project_id
   and c.table_type = 'INGESTION' and upper(c.is_active) = 'Y'
   and lower(d.tbl_type) in ('base', 'dim')
   and upper(trim(d.raw_source)) not like 'PARKED%'
"""

# What the legacy 04:00 / 08:45 passes did for these targets since the slot (shadow nights compare against it).
LEGACY_SQL = """
select lower(trim(target_table_name)), max(status) keep (dense_rank last order by start_time_timestamp)
  from etluser.edp_merge_audit
 where run_id > 0
   and start_time_timestamp >= to_timestamp(:since_utc, 'YYYY-MM-DD HH24:MI:SS')
 group by lower(trim(target_table_name))
"""


# Scripts of the OTHER projects (same membership rule as SCRIPTS_SQL): an upstream named here is waited for.
OTHERS_SQL = """
select lower(trim(d.target_table)), max(c.project_id)
  from etluser.edp_merge_registry d
  join etluser.edp_job_registry c
    on upper(trim(d.raw_source)) = upper(c.schema_name || '.' || c.table_name)
 where c.project_id <> :project_id
   and c.table_type = 'INGESTION' and upper(c.is_active) = 'Y'
   and lower(d.tbl_type) in ('base', 'dim')
   and upper(trim(d.raw_source)) not like 'PARKED%'
 group by lower(trim(d.target_table))
"""


def read_scripts(project_id: str) -> tuple[list[logic.Script], dict[str, str]]:
    """The project's scripts, and {target: project} of the scripts the other projects load."""
    with connect("select_merges") as cur:
        cur.execute(SCRIPTS_SQL, project_id=project_id)
        scripts = [logic.Script.from_row(*row) for row in cur.fetchall()]
        cur.execute(OTHERS_SQL, project_id=project_id)
        others = dict(cur.fetchall())
    return scripts, others


# Per target since tonight's start: any SUCCESS, and the status of the latest row (all runs: Airflow, re-run, manual).
TONIGHT_SQL = """
select lower(trim(target_table_name)),
       max(case when status = 'SUCCESS' then 1 else 0 end),
       max(status) keep (dense_rank last order by start_time_timestamp)
  from etluser.edp_merge_audit
 where start_time_timestamp >= to_timestamp(:since_utc, 'YYYY-MM-DD HH24:MI:SS')
   and target_table_name is not null
 group by lower(trim(target_table_name))
"""


def tonight_start_utc(slot: datetime) -> str:
    """20:00 local of the day before the slot (local, naive), as UTC text for the audit (UTC timestamps)."""
    start = pendulum.datetime(slot.year, slot.month, slot.day, *TONIGHT_FROM, tz=LOCAL).subtract(days=1)
    return start.in_timezone("UTC").format("YYYY-MM-DD HH:mm:ss")


def tonight_states(since_utc: str, targets: list[str] | None = None) -> dict[str, tuple[bool, str | None]]:
    """{target: (has a SUCCESS tonight, latest status tonight)}; only the given targets when a list is passed."""
    with connect("tonight") as cur:
        cur.execute(TONIGHT_SQL, since_utc=since_utc)
        rows = {t: (bool(ok), status) for t, ok, status in cur.fetchall()}
    return rows if targets is None else {t: rows[t] for t in targets if t in rows}


# The runner's refusal reason, from the SKIPPED audit row it writes before raising ORA-20901.
REFUSAL_SQL = """
select error_message from (
  select error_message from etluser.edp_merge_audit
   where run_id < 0 and lower(trim(target_table_name)) = :target
     and start_time_timestamp > systimestamp - interval '1' hour
   order by start_time_timestamp desc)
 where rownum = 1
"""


class MergeError(Exception):
    """The runner ran the script and it failed (ORA-20902): notifyJob is still posted, then the task fails."""


def run_merge(target: str) -> None:
    """One MERGE. A refusal because the target or one of its upstreams is BUSY (being merged right now, by another
    project's DAG or a manual run) is retried: the MERGE did not start, so the retry is its first run. A script that
    ran and failed raises MergeError; every other failure or refusal fails the task at once (the runner decides)."""
    with connect("merge") as cur:
        try:
            cur.callproc("ETLUSER.RUN_MERGE_WITH_DEPS", keyword_parameters={"p_table": target, "p_downstream": "N"})
        except Exception as exc:  # noqa: BLE001 - classified below
            reason = ""
            if ora_code(exc) == 20902:
                raise MergeError(f"{target}: {exc}") from exc
            if ora_code(exc) == 20901:
                cur.execute(REFUSAL_SQL, target=target)
                row = cur.fetchone()
                reason = str(row[0]) if row and row[0] else ""
            if logic.busy_refusal(reason):
                raise RuntimeError(f"{target}: {reason} - retried later") from exc
            raise AirflowFailException(f"{target}: {exc} {reason}".strip()) from exc
    log.info("%s loaded through RUN_MERGE_WITH_DEPS", target)


def notify(target: str) -> str:
    """POST {"jobName": target, "value": "0"} to the notifyJob service (what the OLD-LOAD pipeline did after
    each MERGE). Returns "off", "ok <processId>" or "failed: <reason>"; never raises, so a MERGE is never re-run for it."""
    import time
    import urllib.request

    if not NOTIFY_URL or variable(NOTIFY_VAR, "off").strip().lower() != "on":
        return "off"
    body = json.dumps({"jobName": target, "value": "0"}).encode()
    last = ""
    for wait in NOTIFY_TRIES:
        time.sleep(wait)
        req = urllib.request.Request(NOTIFY_URL, data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=NOTIFY_TIMEOUT) as resp:
                answer = resp.read(2000).decode(errors="replace")
            verdict = logic.notify_verdict(answer)
            if verdict.startswith("ok"):
                log.info("notifyJob %s: %s", target, verdict)
                return verdict
            last = verdict
        except Exception as exc:  # noqa: BLE001 - network or HTTP error: try again
            last = f"failed: {str(exc)[:200]}"
        log.warning("notifyJob %s: %s", target, last)
    return last


def legacy_states(targets: list[str], since_utc: str) -> dict[str, str]:
    with connect("wait_legacy") as cur:
        cur.execute(LEGACY_SQL, since_utc=since_utc)
        states = dict(cur.fetchall())
    return {t: states.get(t, "DID NOT RUN") for t in targets}


# ---- source readiness -------------------------------------------------------------------------------------------------
# The source side runs in the /opt/realtime Python (thick client; the Airflow venv has thin mode only), as the key count
# test does. CORE login: Airflow connection edp_prd_core_ro when it exists, else the read-only CORE standby login of
# /opt/realtime/.env. The password goes to the child's environment only.

RT_PYTHON = "/opt/realtime/.venv/bin/python"
RT_CLIENT_ENV = "/opt/realtime/client.env"
PROBE_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "edp_source_probe.py")
SOURCE_CONN = {"CORE": "edp_prd_core_ro"}
_PLAIN = re.compile(r"^[A-Z][A-Z0-9_$#]{0,127}(\.[A-Z][A-Z0-9_$#]{0,127})?$")


def base_rows(sr: logic.SourceReady) -> int:
    """Rows of the newest snapshot slice of the BASE table (the reference the MERGE's guard compares with)."""
    for name in (sr.base_table.upper(), sr.snapshot_column.upper()):
        if not _PLAIN.match(name):
            raise ValueError(f"not a plain identifier: {name!r}")
    t, c = sr.base_table.upper(), sr.snapshot_column.upper()
    with connect("wait_source") as cur:
        cur.execute(f"select count(*) from {t} where {c} = (select max({c}) from {t})")
        return int(cur.fetchone()[0])


def probe_source(sr: logic.SourceReady) -> dict:
    """One read of the source (edp_source_probe.py): rows, newest day, newest write time, source clock."""
    env, login = dict(os.environ), {}
    conn_id = SOURCE_CONN.get(sr.system)
    try:
        conn = BaseHook.get_connection(conn_id) if conn_id else None
    except Exception:  # noqa: BLE001 - optional for CORE (the probe falls back to /opt/realtime/.env)
        conn = None
    if conn is not None:
        extra = conn.extra_dejson
        login = {"user": conn.login, "dsn": extra.get("dsn") or f"{conn.host}:{conn.port}/{conn.schema}",
                 "client_lib": extra.get("client_lib"), "config_dir": extra.get("config_dir")}
        env["SRC_PROBE_PASSWORD"] = conn.password
    with tempfile.TemporaryDirectory(prefix="srcprobe_") as tmp:
        spec, out = os.path.join(tmp, "spec.json"), os.path.join(tmp, "out.json")
        with open(spec, "w") as fh:
            json.dump({"system": sr.system, "table": sr.table, "day_column": sr.day_column,
                       "write_columns": list(sr.write_columns), "call_timeout_s": 600, **login}, fh)
        cmd = f"set -a; . {RT_CLIENT_ENV}; set +a; exec {RT_PYTHON} {PROBE_SCRIPT} {spec} {out}"
        proc = subprocess.run(["bash", "-c", cmd], env=env, cwd=tmp, capture_output=True, text=True, timeout=900)
        if proc.returncode != 0 or not os.path.exists(out):
            raise RuntimeError(f"source probe failed ({proc.returncode}): {proc.stderr[-400:]}")
        with open(out) as fh:
            return json.load(fh)


def _dt(v):
    return datetime.fromisoformat(v) if v else None


# ---- the DAG ---------------------------------------------------------------------------------------------------------

def _local(ts) -> datetime:
    return pendulum.instance(ts).in_timezone(LOCAL).naive()


def merge_target(target: str, external: list[str], slot: datetime, ti) -> str:
    """One merge task: wait for the upstreams of other projects, run the MERGE, post notifyJob. Returns the target
    (the reports count returned targets as loaded)."""
    if external:
        until = slot.replace(hour=WAIT_UNTIL[0], minute=WAIT_UNTIL[1], second=0, microsecond=0)
        states = tonight_states(tonight_start_utc(slot), external)
        verdict, why = logic.external_verdict(states, external, pendulum.now(LOCAL).naive() >= until)
        log.info("%s: %s (%s)", target, verdict, why)
        if verdict == logic.FAIL:
            raise AirflowFailException(f"{target}: {why}")
        if verdict == logic.WAIT:
            raise RuntimeError(f"{target}: {why} - checked again in 10 min")   # task retry, no runner call
    try:
        run_merge(target)
    except MergeError as exc:
        status = notify(target)          # the OLD-LOAD pipeline posted it after a failed script too
        log.info("notifyJob %s after a failed MERGE: %s", target, status)
        raise AirflowFailException(str(exc)) from exc
    status = notify(target)
    if status.startswith("failed"):
        ti.xcom_push(key="notify", value=f"{target}: {status}")
    return target


def runnable_level(k: int, sel: dict, ti) -> list[dict]:
    """Level k of a selection minus the targets whose upstream in the selection did not load in an earlier level."""
    level = sel.get(f"level_{k}", [])
    loaded = set()
    for j in range(k):
        loaded |= set(logic.as_list(ti.xcom_pull(task_ids=f"merge_l{j}")))
    run, held = logic.runnable([x["target"] for x in level], sel.get("upstreams", {}), loaded)
    if held:
        log.warning("level %s: left out %s", k, held)
        ti.xcom_push(key="held", value=held)
    return [x for x in level if x["target"] in run]


def merge_levels(levels: int, callable_, select_t, pool: str, parallel: int, tries: int):
    """targets_l<k> -> merge_l<k>[*] for k < levels, chained after select_t; returns the last task."""
    last = select_t
    for k in range(levels):
        targets_t = PythonOperator(task_id=f"targets_l{k}", python_callable=callable_["targets"], op_kwargs={"k": k},
                                   trigger_rule="all_done")      # one failed MERGE never blocks the next level
        merge_t = PythonOperator.partial(
            task_id=f"merge_l{k}",
            python_callable=callable_["merge"],
            pool=pool,
            max_active_tis_per_dagrun=parallel,
            trigger_rule="none_failed",          # an empty level (skipped) does not block the next one
            map_index_template="{{ task.op_kwargs['target'] }}",
            execution_timeout=timedelta(hours=2),
            retries=tries,                       # waits, BUSY refusals, a failed connect (the rest fails at once)
            retry_delay=timedelta(minutes=10),
        ).expand(op_kwargs=targets_t.output)
        last >> targets_t >> merge_t
        last = merge_t
    return last


def build_project_dag(cfg: ProjectConfig, *, branch: str | None = None, dbt_env: dict | None = None) -> DAG:
    dag_id = f"edp_project_{cfg.slug}" + (f"__{branch}" if branch else "")
    asset = Asset(f"edp_base_{cfg.slug}")

    def prepare(dag_run=None) -> dict:
        mode = ownership(cfg.project_id)      # connects, so the DB_NAME guard runs first
        slot = _local(dag_run.run_after)
        log.info("%s %s: mode %s, slot %s", ENVIRONMENT, cfg.project_id, mode, slot)
        if branch and mode == "own":
            raise AirflowFailException("a branch copy of the DAG never runs an owned project: use shadow")
        return {"mode": mode, "slot": slot.isoformat(sep=" ")}

    def source_done(ti=None):
        sr = cfg.source_ready
        prep = ti.xcom_pull(task_ids="prepare") or {}
        if prep.get("mode") != "own":
            return PokeReturnValue(is_done=True, xcom_value={"ready": None, "why": "shadow: no wait"})
        give_up = datetime.fromisoformat(prep["slot"]) + timedelta(minutes=sr.max_wait_minutes)
        try:
            p = probe_source(sr)
            ready, why = logic.source_ready_verdict(p["rows"], _dt(p["max_day"]), _dt(p["last_write"]),
                                                    _dt(p["source_now"]), base_rows(sr), sr.min_share, sr.quiet_minutes)
        except Exception as exc:  # noqa: BLE001 - a failed probe is retried at the next poke, until give_up
            p, ready, why = {}, False, f"probe failed: {str(exc)[:300]}"
        log.info("%s source %s: ready=%s (%s) %s", cfg.project_id, sr.table, ready, why, p)
        if not ready and pendulum.now(LOCAL).naive() >= give_up:
            log.warning("%s: source not ready at %s (%s): launching anyway, the MERGE guard protects BASE",
                        cfg.project_id, give_up, why)
            return PokeReturnValue(is_done=True, xcom_value={"ready": False, "why": why, "gave_up": True})
        return PokeReturnValue(is_done=ready, xcom_value={"ready": ready, "why": why})

    def launch(ti=None) -> dict:
        prep = ti.xcom_pull(task_ids="prepare")
        runs: list[str] = []
        if prep["mode"] == "own" and cfg.launch == "dataflow":
            since, runs = launch_dataflow(cfg.project_id, dag_id)
            log.info("%s launched at %s (local, DB clock): %s Data Flow run(s)", cfg.project_id, since, len(runs))
        elif prep["mode"] == "own":
            since = launch_group(cfg.project_id)
            log.info("%s launched at %s (local, DB clock)", cfg.project_id, since)
        else:
            since = (datetime.fromisoformat(prep["slot"]) - SHADOW_LEAD).isoformat(sep=" ")
            log.info("shadow: nothing launched; sensing the DI-scheduled run from %s", since)
        deadline = datetime.fromisoformat(since) + cfg.ingestion_timeout
        return {"since": since, "deadline": deadline.isoformat(sep=" "), "runs": runs}

    def select(ti=None) -> dict:
        mode = ti.xcom_pull(task_ids="prepare")["mode"]
        outcome = ti.xcom_pull(task_ids="wait_ingestion")
        scripts, others = read_scripts(cfg.project_id)
        sel = logic.select_merges(scripts, outcome, cfg.merge_levels, others)
        hand_over = mode == "own" and cfg.airflow_merges
        log.info("%s scripts; run %s; skipped %s; upstreams of other projects %s; merges here: %s",
                 len(scripts), sel.levels, sel.skipped, sel.external, hand_over)
        levels = {f"level_{k}": [{"target": t, "external": sel.external.get(t, [])}
                                 for t in (sel.levels[k] if sel.levels and hand_over else [])]
                  for k in range(cfg.merge_levels)}
        return {**sel.as_xcom(), **levels, "hand_over": hand_over, "scripts": sorted(s.target for s in scripts)}

    def legacy_done(ti=None, dag_run=None):
        if (ti.xcom_pull(task_ids="select_merges") or {}).get("hand_over"):
            return PokeReturnValue(is_done=True, xcom_value={})
        scripts = (ti.xcom_pull(task_ids="select_merges") or {}).get("scripts", [])
        since_utc = pendulum.instance(dag_run.run_after).in_timezone("UTC").naive() - SHADOW_LEAD
        legacy = legacy_states(scripts, since_utc.isoformat(sep=" ", timespec="seconds"))
        slot = _local(dag_run.run_after)
        cutoff = slot.replace(hour=LEGACY_END[0], minute=LEGACY_END[1])
        settled = all(s not in ("RUNNING", "DID NOT RUN") for s in legacy.values())
        return PokeReturnValue(is_done=settled or pendulum.now(LOCAL).naive() >= cutoff, xcom_value=legacy)

    def report(ti=None) -> None:
        mode = (ti.xcom_pull(task_ids="prepare") or {}).get("mode")
        outcome = ti.xcom_pull(task_ids="wait_ingestion") or {}
        sel = ti.xcom_pull(task_ids="select_merges") or {}
        planned = [t for level in sel.get("levels", []) for t in level]
        if mode is None or not sel:
            raise AirflowFailException("prepare or select_merges did not finish: see their logs")
        if sel.get("hand_over"):
            done, held, rb_failed = set(), {}, []
            for k in range(cfg.merge_levels):
                done |= set(logic.as_list(ti.xcom_pull(task_ids=f"merge_l{k}")))
                for item in logic.as_list(ti.xcom_pull(task_ids=f"targets_l{k}", key="held")):
                    held.update(item)
                rb_failed += logic.as_list(ti.xcom_pull(task_ids=f"merge_l{k}", key="notify"))
            states = {t: ("success" if t in done else f"not loaded ({held[t]})" if t in held else "not loaded")
                      for t in planned}
            problems = logic.report_problems(mode, outcome, sel.get("skipped", {}), states)
            problems += [f"notifyJob {x}" for x in rb_failed]
        else:
            legacy = ti.xcom_pull(task_ids="wait_legacy") or {}
            ran = sorted(t for t, s in legacy.items() if s == "SUCCESS")
            problems = logic.report_problems(mode, outcome, sel.get("skipped", {}), {})
            if sorted(planned) != ran:
                problems.append(f"{mode} plan {sorted(planned)} != legacy SUCCESS {ran} (legacy states {legacy})")
        log.info("PROJECT REPORT %s", {"env": ENVIRONMENT, "project": cfg.project_id, "mode": mode, "merges": cfg.merges,
                                         "tables": len(outcome), "planned": planned, "problems": problems})
        if problems:
            raise AirflowFailException(f"{cfg.project_id} {mode}: {len(problems)} problem(s): {problems}")

    def targets(k: int, ti=None) -> list[dict]:
        """Level k minus the targets whose in-project upstream did not load in an earlier level (failed, refused,
        waited in vain): the rest of the level still runs."""
        return runnable_level(k, ti.xcom_pull(task_ids="select_merges") or {}, ti)

    def merge_one(target: str, external: list | None = None, dag_run=None, ti=None) -> str:
        return merge_target(target, external or [], _local(dag_run.run_after), ti)

    with DAG(
        dag_id=dag_id,
        description=f"{cfg.project_id}: ingestion -> MERGEs of the tables that loaded tonight",
        start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL),
        schedule=None if branch else cfg.schedule,
        catchup=False,
        max_active_runs=1,
        default_args={"owner": cfg.owner, "retries": 0, "execution_timeout": timedelta(hours=1)},
        tags=["edp", "project", cfg.slug] + (["branch"] if branch else []),
    ) as dag:
        prep_t = PythonOperator(task_id="prepare", python_callable=prepare)
        launch_t = PythonOperator(task_id="launch_ingestion", python_callable=launch,
                                  execution_timeout=timedelta(minutes=30))
        wait_t = IngestionOutcomeSensor(
            task_id="wait_ingestion",
            project_id=cfg.project_id,
            since="{{ ti.xcom_pull(task_ids='launch_ingestion')['since'] }}",
            deadline="{{ ti.xcom_pull(task_ids='launch_ingestion')['deadline'] }}",
            mode="reschedule",
            poke_interval=300,
            timeout=(cfg.ingestion_timeout + timedelta(hours=1)).total_seconds(),
            execution_timeout=None,
        )
        select_t = PythonOperator(task_id="select_merges", python_callable=select)
        if cfg.source_ready:
            sr = cfg.source_ready
            ready_t = PythonSensor(task_id="wait_source", python_callable=source_done, mode="reschedule",
                                   poke_interval=sr.poke_minutes * 60,
                                   timeout=(sr.max_wait_minutes + 60) * 60, execution_timeout=None)
            prep_t >> ready_t >> launch_t
        else:
            prep_t >> launch_t
        launch_t >> wait_t >> select_t

        # 60 tries x 10 min covers a 00:00 slot until WAIT_UNTIL (08:30)
        last = merge_levels(cfg.merge_levels, {"targets": targets, "merge": merge_one}, select_t,
                            cfg.merge_pool, cfg.merge_parallel, tries=60)

        if cfg.dbt_selector:
            dbt_t = BashOperator(
                task_id="dbt_build",
                bash_command=f"/opt/dbt/bin/dbt-run build --selector {cfg.dbt_selector}",
                env=dbt_env, append_env=True,
                retries=1,                               # dbt build is idempotent (incremental merge models)
                trigger_rule="none_failed",
                execution_timeout=timedelta(hours=2),
            )
            last >> dbt_t
            last = dbt_t

        legacy_t = PythonSensor(task_id="wait_legacy", python_callable=legacy_done, trigger_rule="all_done",
                                mode="reschedule", poke_interval=900, timeout=12 * 60 * 60, execution_timeout=None)
        last >> legacy_t
        last = legacy_t

        report_t = PythonOperator(task_id="report", python_callable=report, trigger_rule="all_done", outlets=[asset])
        last >> report_t
    return dag


# ---- 08:45 re-run (successor of OLD-LOAD's MERGE_RERUN_PIPELINE) ----------------------------------------
# Scripts of the projects whose MERGEs Airflow runs, whose RAW source loaded tonight and which have no SUCCESS MERGE
# tonight (failed, refused, waited in vain, never started): run again once, in dependency order, through the same merge
# task (runner + notifyJob). Projects whose MERGEs are still left to the legacy pass are not touched.

RERUN_LEVELS = 8            # DEPENDENT_TO depth over all projects is 6
RERUN_SCHEDULE = "45 8 * * *"

OWNED_SCRIPTS_SQL = """
select d.script_id, d.target_table, d.raw_source, d.dependent_to, d.run_order, c.project_id
  from etluser.edp_merge_registry d
  join etluser.edp_job_registry c
    on upper(trim(d.raw_source)) = upper(c.schema_name || '.' || c.table_name)
  join etluser.edp_dwh_owner o
    on o.project_id = c.project_id and upper(o.owner) = 'AIRFLOW'
 where c.table_type = 'INGESTION' and upper(c.is_active) = 'Y'
   and lower(d.tbl_type) in ('base', 'dim')
   and upper(trim(d.raw_source)) not like 'PARKED%'
"""

# RAW tables (not _DELTA) with a SUCCESS run since tonight's start (EDP_JOB_AUDIT is local time).
RAW_LOADED_SQL = """
select distinct upper(regexp_substr(table_name, '\\.(.*)', 1, 1, null, 1))
  from etluser.edp_job_audit
 where run_status = 'SUCCESS' and table_name like '%RAW%'
   and start_time >= to_date(:since_local, 'YYYY-MM-DD HH24:MI:SS')
"""


def rerun_plan(slot: datetime) -> logic.Selection:
    airflow_projects = {p.project_id for p in PROJECTS.values() if p.airflow_merges}
    since_utc = tonight_start_utc(slot)
    since_local = pendulum.parse(since_utc, tz="UTC").in_timezone(LOCAL).format("YYYY-MM-DD HH:mm:ss")
    with connect("rerun") as cur:
        cur.execute(OWNED_SCRIPTS_SQL)
        rows = cur.fetchall()
        cur.execute(RAW_LOADED_SQL, since_local=since_local)
        raw_loaded = {r[0] for r in cur.fetchall() if r[0]}
    scripts = [logic.Script.from_row(*r[:5]) for r in rows if r[5] in airflow_projects]
    tonight = tonight_states(since_utc)
    log.info("re-run: %s scripts in %s projects, %s RAW tables loaded tonight", len(scripts), len(airflow_projects),
             len(raw_loaded))
    return logic.rerun_targets(scripts, raw_loaded, tonight, RERUN_LEVELS)


def build_rerun_dag(*, branch: str | None = None) -> DAG:
    """branch: from a feature-branch checkout the DAG gets its own id and no schedule, and never merges (find only)."""
    def find(dag_run=None) -> dict:
        sel = rerun_plan(_local(dag_run.run_after))
        log.info("re-run levels %s; left out %s%s", sel.levels, sel.skipped, " (branch copy: nothing runs)" if branch else "")
        levels = {f"level_{k}": [{"target": t} for t in (sel.levels[k] if sel.levels and not branch else [])]
                  for k in range(RERUN_LEVELS)}
        return {**sel.as_xcom(), **levels}

    def targets(k: int, ti=None) -> list[dict]:
        return runnable_level(k, ti.xcom_pull(task_ids="find_targets") or {}, ti)

    def merge_one(target: str, dag_run=None, ti=None) -> str:
        return merge_target(target, [], _local(dag_run.run_after), ti)

    def report(ti=None) -> None:
        sel = ti.xcom_pull(task_ids="find_targets")
        if sel is None:
            raise AirflowFailException("find_targets did not finish: see its log")
        planned = [t for level in sel.get("levels", []) for t in level]
        done, rb_failed = set(), []
        for k in range(RERUN_LEVELS):
            done |= set(logic.as_list(ti.xcom_pull(task_ids=f"merge_l{k}")))
            rb_failed += logic.as_list(ti.xcom_pull(task_ids=f"merge_l{k}", key="notify"))
        problems = [f"merge {t}: not loaded" for t in planned if t not in done]
        problems += [f"merge {t} left out: {why}" for t, why in sorted(sel.get("skipped", {}).items())]
        problems += [f"notifyJob {x}" for x in rb_failed]
        log.info("RERUN REPORT %s", {"env": ENVIRONMENT, "planned": planned, "loaded": sorted(done), "problems": problems})
        if problems:
            raise AirflowFailException(f"re-run: {len(problems)} problem(s): {problems}")

    with DAG(
        dag_id="edp_dwh_rerun" + (f"__{branch}" if branch else ""),
        description="08:45 local: MERGEs of tonight that did not load, once more (successor of the 08:45 DI pass)",
        start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL),
        schedule=None if branch else RERUN_SCHEDULE,
        catchup=False,
        max_active_runs=1,
        default_args={"owner": "data-platform", "retries": 0, "execution_timeout": timedelta(hours=1)},
        tags=["edp", "dwh", "rerun"] + (["branch"] if branch else []),
    ) as dag:
        find_t = PythonOperator(task_id="find_targets", python_callable=find)
        last = merge_levels(RERUN_LEVELS, {"targets": targets, "merge": merge_one}, find_t, "default_pool", 4, tries=3)
        report_t = PythonOperator(task_id="report", python_callable=report, trigger_rule="all_done")
        last >> report_t
    return dag
