# ---------------------------------------------------------------------------------------------------------------
# EDPSPARK batch runner 0.3.0 — several ingestion tables (delta + postprocess) in ONE Spark application, for every
# ingestion job version (1.0.0, 2.0.0, 2.0.1, 2.1.0).
#
# Runs on the unchanged PROD framework zip edpspark-framework-1.1 (1.0 plus SharePoint methods only). The PROD
# job sources (IngestionJob of each version, IngestionJobPostProcess 1.0.0) are embedded verbatim by
# build_batch_script.py below this section; this section only overrides EdpSpark lifecycle hooks:
#   * job arguments come from the batch, not from sys.argv;
#   * every table gets its own settings view (edpspark.* properties never reach the shared SparkConf);
#   * audit key (TASK_RUN_ID) = <Data Flow run name>:<TABLE_ID>, unique per table and step;
#   * the metadata pool and the Spark session are shared and closed/stopped once, at the end of the batch;
#   * one table's error is recorded in its audit row and does not stop the batch;
#   * per table: delta first, postprocess only after a successful delta, same process date (as the DI pipeline);
#     a table without an active _DELTA row gets one full-load step (the pipeline's HAS_DELTA = N branch).
#
# 0.2.0 adds what the launcher needs to run a whole group while other groups stay on DI (migration by group):
#   * --project P: the table list is read from EDP_JOB_REGISTRY with the launcher's own query;
#   * --exclude-table-ids: tables the launcher keeps on their per-table DI pipeline (the launcher owns that rule);
#   * --part k/N: a balanced split, longest tables first, computed identically by every part (same inputs);
#   * --table-timeout-minutes: a delta / full-load step running longer is cancelled (its Spark job group);
#   * --max-run-minutes: no table starts after this point, so the run ends before the application's hard limit.
# --jobs (0.1.0 contract) still works for manual side-by-side runs.
#
# 0.3.0 runs every ingestion version in the same application (one run = one group = one version):
#   * the version comes from EDP_BATCH_GROUP_CFG.INGESTION_VERSION (--project) or --ingestion-version (--jobs, checked
#     against the cfg row when there is one); a missing, unknown or contradictory version fails the run before the
#     first table, never a default: 1.0.0 builds EDP_ROW_HASH in Oracle, 2.x in Spark, so a table must not switch;
#   * each PROD job source is embedded as text and executed into its own module namespace only when its version is
#     selected (no renaming, no shared globals; the 2.1.0 SharePoint imports load only for 2.1.0);
#   * the embedded text is checked against its sha256 before it is executed.
#
# 0.3.1 adds --postprocess-only (with --jobs), to re-make a RAW slice that a failed postprocess never wrote while its
# delta succeeded (Spark "Authorized committer" aborts): the run's process date is the missed night's load_dt, only the
# verbatim IngestionJobPostProcess runs. It reads that night's _DELTA partition (sourcing TRANSACTION_DATE), anti-joins
# the whole RAW folder on EDP_ROW_HASH and writes what is left as the slice. The delta step and its watermark are not
# touched. Before any table starts, every table must pass a preflight, else the run fails: the _DELTA slice of the
# date holds data files, and the RAW slice holds no data file and no _temporary folder (an existing slice would be
# overwritten with only the rows it does not already hold, i.e. emptied). Scheduled group runs are unchanged.
#
# 0.3.2 is the backfill application of the Airflow commit-error sensor; the nightly batch loader stays on 0.3.0. It adds two cleanup modes, both limited to the one
# slice folder load_dt=<process date>/ of each job given:
#   * --clean-failed-slice (with --postprocess-only): before the preflight, removes what an aborted Spark commit left:
#     the _temporary folder (each .parquet under it copied to quarantine/autobf/<date>/ first, the copy's size checked)
#     and, when the slice has no _SUCCESS, its part files. A complete slice (_SUCCESS + parts) keeps its files, loses
#     only a _temporary folder, and is not re-made. Any other folder in the slice stops the run before any delete.
#   * --clean-only (with --jobs, base or _DELTA names): the same cleanup and nothing else (a failed _DELTA job loses no
#     data, its watermark did not move; only the leftovers would break the next night).
# Neither mode writes audit rows; the postprocess the cleanup precedes writes its own, as in 0.3.1.
#
# 0.3.3 adds --job-dates (with --postprocess-only): JOB=LOAD_DT,... re-makes several missed slices with a DIFFERENT
# process date per table in one run (before the batch migration every table wrote its own load_dt, so 0.3.1 could
# bundle nothing). Per table: its own job arguments (PROCESS_DATE), its own context-service view (the framework
# resolves the sourcing TRANSACTION_DATE, i.e. which _DELTA slice is read, from that service's process date; the
# view shares the session pool) and its own preflight paths. A table appears at most once per run (audit key
# <run>:<TABLE_ID>; two postprocesses of one RAW table must not run side by side): several nights of one table go in
# consecutive runs, oldest first, as the single-run path does. Cleanup modes are not combined with --job-dates.
# ---------------------------------------------------------------------------------------------------------------
import argparse
import copy
import hashlib
import json
import re
import statistics
import threading
import time
import traceback
import types
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Set

from pyspark import SparkConf, SparkFiles
from pyspark.sql import SparkSession

from edp_data_engineering.enums.job_arguments import JobArgument
from edp_data_engineering.service.job_argument_service import JobArgumentService
from edp_data_engineering.service.file_properties_service import FilePropertiesService
from edp_data_engineering.service.context_properties_service import ContextPropertiesService
from edp_data_engineering.service.edpspark_service import EdpSparkService
from edp_data_engineering.logger.edpspark_logger_service import EdpSparkLogger

BATCH_RUNNER_VERSION = "0.3.3"
INGESTION_VERSIONS = ("1.0.0", "2.0.0", "2.0.1", "2.1.0")
_RUN_NAME_KEY = "spark.kubernetes.driverEnv.DATAFLOW_RUN_NAME"
_PROCESS_DATE_FORMAT = "%Y-%m-%d-%H-%M-%S"
MAX_PARTS = 8
MAX_THREADS = 8
TIMING_WINDOW_DAYS = 30                 # nights used to estimate a table's time (balancing only)
NIGHT_SHIFT = timedelta(hours=12)       # a step at 23:58 and one at 00:03 belong to the same night
DEFAULT_TABLE_MINUTES = 1.0             # estimate for a table without history when no other table has one

# The table list of LAUNCH_TABLE_INGESTION (INGESTION rows that are not _DELTA, active, plus the active _DELTA
# row of the same schema). The NOT LIKE '%_DELTA' is the launcher's predicate verbatim, so both see the same tables.
PROJECT_TABLES_SQL = """
SELECT ING.TABLE_ID, ING.SCHEMA_NAME, ING.TABLE_NAME, DELTA.TABLE_ID AS DELTA_TABLE_ID
  FROM EDP_JOB_REGISTRY ING
  LEFT JOIN EDP_JOB_REGISTRY DELTA
    ON DELTA.PROJECT_ID = ING.PROJECT_ID
   AND DELTA.SCHEMA_NAME = ING.SCHEMA_NAME
   AND DELTA.TABLE_NAME = ING.TABLE_NAME || '_DELTA'
   AND DELTA.TABLE_TYPE = 'INGESTION'
   AND DELTA.IS_ACTIVE = 'Y'
 WHERE ING.PROJECT_ID = :project_id
   AND ING.TABLE_NAME NOT LIKE '%_DELTA'
   AND ING.TABLE_TYPE = 'INGESTION'
   AND ING.IS_ACTIVE = 'Y'
"""

# Successful steps of the project's ingestion tables that ended before midnight of the process date (audit times are
# Etc/GMT-1). Every part of a run gets the same process date, so every part reads the same rows.
STEP_TIMES_SQL = """
SELECT A.TABLE_ID, A.START_TIME, A.END_TIME
  FROM EDP_JOB_AUDIT A
  JOIN EDP_JOB_REGISTRY C ON C.TABLE_ID = A.TABLE_ID
 WHERE C.PROJECT_ID = :project_id
   AND C.TABLE_TYPE = 'INGESTION'
   AND A.RUN_STATUS = 'SUCCESS'
   AND A.START_TIME >= :window_start
   AND A.END_TIME < :window_end
"""

# The group's ingestion version (NOT NULL in the cfg table; no row or no value is an error, never a default).
INGESTION_VERSION_SQL = """
SELECT INGESTION_VERSION
  FROM EDP_BATCH_GROUP_CFG
 WHERE PROJECT_ID = :project_id
"""


# Storage of one ingestion job (--postprocess-only preflight): the base job and its _DELTA job.
TABLE_STORAGE_SQL = """
SELECT TABLE_ID, HOST, LOCATION, PARTITION_NAME
  FROM EDP_JOB_REGISTRY
 WHERE PROJECT_ID = :project_id
   AND SCHEMA_NAME = :schema_name
   AND TABLE_NAME = :table_name
   AND TABLE_TYPE = 'INGESTION'
   AND IS_ACTIVE = 'Y'
"""


class BatchIsolationError(Exception):
    """A table changed the shared Spark configuration; the batch stops to protect the remaining tables."""


class BatchVersionError(Exception):
    """The run's ingestion version is missing, unknown or contradictory, or its job source is not the PROD one;
    no table is started."""


class BatchPreflightError(Exception):
    """--postprocess-only: a table failed the slice preflight; no table is started."""


class BatchCleanupError(Exception):
    """--clean-failed-slice / --clean-only: a slice holds something the cleanup may not touch, or a quarantine copy
    failed; the run stops (deletes already made for earlier slices are logged)."""


@dataclass(frozen=True)
class EmbeddedSource:
    name: str             # PROD file name, also the file name in tracebacks
    sha256: str           # of `text` (LF line endings, as Python reads the PROD file)
    prod_sha256: str      # of the PROD object as downloaded (CRLF), for the record
    text: str


def load_embedded(source: EmbeddedSource, class_name: str) -> type:
    """Executes one PROD job source into its own module namespace and returns its job class.

    The module is not registered in sys.modules, so its names never meet another version's, and Spark pickles any
    closure defined in it by value."""
    actual = hashlib.sha256(source.text.encode("utf-8")).hexdigest()
    if actual != source.sha256:
        raise BatchVersionError(f"EMBEDDED SOURCE {source.name}: sha256 {actual} != {source.sha256}")
    module = types.ModuleType("edp_embedded_" + re.sub(r"\W", "_", source.name.removesuffix(".py")))
    exec(compile(source.text, source.name, "exec"), module.__dict__)
    return getattr(module, class_name)


def batch_job_class(source: EmbeddedSource, class_name: str) -> type:
    """The embedded job class running as one table of a batch."""
    job_class = load_embedded(source, class_name)
    label = re.sub(r"\W", "_", source.name.removesuffix(".py"))
    return type(f"Batch_{label}", (BatchJobMixin, job_class), {"__doc__": f"{source.name} as one table of a batch."})


@dataclass(frozen=True)
class BatchTable:
    job_name: str                    # PROJECT_ID.SCHEMA.TABLE (base job; the delta job is <job_name>_DELTA)
    table_id: Optional[int] = None   # base TABLE_ID (None for --jobs runs)
    has_delta: bool = True           # False: one full-load step, as the pipeline's HAS_DELTA = N branch
    est_minutes: float = 0.0         # estimated delta + postprocess minutes (balancing and order only)
    process_date_arg: Optional[str] = None   # --job-dates: this table's missed load_dt (None = the run's date)


class BatchCatalog:
    """Read-only metadata queries of the runner, on the framework's session pool."""

    def __init__(self, pool) -> None:
        self._pool = pool

    def _rows(self, sql: str, binds: Dict[str, Any]) -> List[Dict[str, Any]]:
        connection = self._pool.acquire()
        try:
            with connection.cursor() as cursor:
                cursor.execute(sql, binds)
                columns = [c[0] for c in cursor.description]
                return [dict(zip(columns, row)) for row in cursor.fetchall()]
        finally:
            self._pool.release(connection)

    def project_tables(self, project_id: str) -> List[Dict[str, Any]]:
        return self._rows(PROJECT_TABLES_SQL, {"project_id": project_id})

    def step_times(self, project_id: str, window_start: datetime, window_end: datetime) -> List[Dict[str, Any]]:
        return self._rows(STEP_TIMES_SQL, {"project_id": project_id, "window_start": window_start,
                                           "window_end": window_end})

    def ingestion_version(self, project_id: str) -> Optional[str]:
        rows = self._rows(INGESTION_VERSION_SQL, {"project_id": project_id})
        return rows[0]["INGESTION_VERSION"] if rows else None

    def table_storage(self, project_id: str, schema_name: str, table_name: str) -> List[Dict[str, Any]]:
        return self._rows(TABLE_STORAGE_SQL, {"project_id": project_id, "schema_name": schema_name,
                                              "table_name": table_name})


def slice_uri(storage: Dict[str, Any], process_date_arg: str) -> str:
    """The partition folder the framework reads and writes for this process date (build_table_path)."""
    return f"{storage['HOST']}{storage['LOCATION']}{storage['PARTITION_NAME']}={process_date_arg}"


def slice_problems(target_entries: List[Any], delta_entries: List[Any]) -> List[str]:
    """Entries are (name, is_file) of the folder's direct children; None = the folder does not exist."""
    def data_files(entries):
        return [n for n, is_file in entries or [] if is_file and not n.startswith(("_", "."))]
    problems = []
    if not data_files(delta_entries):
        problems.append("the _DELTA slice holds no data file")
    if data_files(target_entries):
        problems.append(f"the RAW slice already holds {len(data_files(target_entries))} data file(s)")
    if any(n == "_temporary" for n, _ in target_entries or []):
        problems.append("the RAW slice holds a _temporary folder (remove it first)")
    return problems


def cleanup_plan(tree: Optional[List[Any]]) -> Dict[str, Any]:
    """What --clean-failed-slice / --clean-only may remove from one slice folder.

    tree: (relative path, is_file, size) of everything under the slice, folders included ("_temporary",
    "_temporary/0/task_x/part-1.parquet", ...); None = the folder does not exist.
    Returns the slice state (as the commit-error sweep names it), the paths to delete (relative; a folder is deleted
    with everything under it), the .parquet files to copy to quarantine first, and the reason to refuse, if any."""
    entries = tree or []
    top = [(p, f, s) for p, f, s in entries if "/" not in p]
    data = sorted(p for p, f, _ in top if f and not p.startswith(("_", ".")))
    success = any(p == "_SUCCESS" and f for p, f, _ in top)
    temporary = any(p == "_temporary" for p, _, _ in top)
    foreign = sorted(p for p, f, _ in top if not f and p != "_temporary")
    quarantine = sorted((p, s) for p, f, s in entries if f and p.startswith("_temporary/") and p.endswith(".parquet"))
    if tree is None:
        state = "MISSING"
    elif data and success:
        state = "COMPLETE"
    elif data:
        state = "PARTIAL"
    elif temporary:
        state = "TEMP"
    else:
        state = "EMPTY"
    delete = (["_temporary"] if temporary else []) + (data if state == "PARTIAL" else [])
    refuse = f"unexpected folder(s) in the slice: {foreign}" if foreign else None
    return {"state": state, "delete": [] if refuse else delete, "quarantine": [] if refuse else quarantine,
            "refuse": refuse}


def quarantine_uri(source_uri: str, day: str) -> str:
    """oci://<bucket>@<ns>/<path> -> oci://<bucket>@<ns>/quarantine/autobf/<day>/<path> (same bucket)."""
    m = re.match(r"^(oci://[^/]+)/(.+)$", source_uri)
    if not m:
        raise BatchCleanupError(f"not an oci:// object path: {source_uri}")
    return f"{m.group(1)}/quarantine/autobf/{day}/{m.group(2)}"


def estimate_minutes(step_rows: List[Dict[str, Any]], delta_to_base: Dict[int, int], base_ids: Set[int]) -> Dict[int, float]:
    """Per base table: mean nightly minutes (delta + postprocess), nights above 3 x the table's median left out."""
    nights: Dict[int, Dict[Any, float]] = {}
    for row in step_rows:
        base = delta_to_base.get(row["TABLE_ID"], row["TABLE_ID"])
        if base not in base_ids:
            continue
        night = (row["START_TIME"] - NIGHT_SHIFT).date()
        minutes = (row["END_TIME"] - row["START_TIME"]).total_seconds() / 60
        per_night = nights.setdefault(base, {})
        per_night[night] = per_night.get(night, 0.0) + minutes
    estimates = {}
    for base, per_night in nights.items():
        values = list(per_night.values())
        limit = 3 * max(statistics.median(values), 1.0)
        kept = [v for v in values if v <= limit]
        estimates[base] = round(sum(kept) / len(kept), 2)
    return estimates


def build_parts(tables: List[BatchTable], parts: int) -> List[List[BatchTable]]:
    """Longest-processing-time split: longest table first, each to the part with the least work so far.
    Deterministic (ties broken by TABLE_ID, then part number), so every part computes the same split."""
    order = sorted(tables, key=lambda t: (-t.est_minutes, t.table_id if t.table_id is not None else 0, t.job_name))
    loads = [0.0] * parts
    result: List[List[BatchTable]] = [[] for _ in range(parts)]
    for table in order:
        index = min(range(parts), key=lambda k: (loads[k], k))
        result[index].append(table)
        loads[index] = round(loads[index] + table.est_minutes, 2)
    return result


def plan_fingerprint(parts: List[List[BatchTable]]) -> str:
    """Same value in every part of a run when they computed the same split (checked in the review)."""
    key = json.dumps([[t.table_id or t.job_name for t in p] for p in parts])
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


class _JobSparkContextView:
    """SparkContext as seen by one table: `_conf` / `getConf()` are a private copy, everything else is shared."""

    def __init__(self, spark_context, conf: SparkConf) -> None:
        self._shared_context = spark_context
        self._conf = conf

    def getConf(self) -> SparkConf:
        copy = SparkConf(loadDefaults=False)
        copy.setAll(self._conf.getAll())
        return copy

    def __getattr__(self, name: str) -> Any:
        return getattr(self._shared_context, name)


class _JobSparkSessionView:
    """SparkSession as seen by one table: shared session, private settings (see _JobSparkContextView)."""

    def __init__(self, spark: SparkSession, conf: SparkConf) -> None:
        self._shared_session = spark
        self.sparkContext = _JobSparkContextView(spark.sparkContext, conf)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._shared_session, name)


class _SharedContextService:
    """Metadata/audit service shared by all tables; close() is deferred to the end of the batch."""

    def __init__(self, service: ContextPropertiesService) -> None:
        self._service = service

    def close(self) -> None:
        pass

    def __getattr__(self, name: str) -> Any:
        return getattr(self._service, name)


class BatchJobMixin:
    """Lifecycle overrides that let a EdpSpark job run as one table of a batch."""

    def __init__(self, batch: "BatchRunner", job_name: str, project_id: str,
                 process_date_arg: Optional[str] = None) -> None:
        super().__init__()
        self._batch = batch
        self._batch_job_name = job_name
        self._batch_project_id = project_id
        self._batch_process_date_arg = process_date_arg or batch.process_date_arg

    def _initialize_job_arguments(self) -> None:
        service = JobArgumentService.__new__(JobArgumentService)
        service._job_arguments = {
            JobArgument.PROJECT_ID.name: self._batch_project_id,
            JobArgument.JOB_NAME.name: self._batch_job_name,
            JobArgument.PROCESS_DATE.name: self._batch_process_date_arg,
            JobArgument.EDP_PROPERTIES_FILE.name: self._batch.properties_file,
        }
        self._job_arguments_service = service
        self._job_arguments = service.job_arguments

    def _initialize_spark_session(self) -> None:
        self._spark = self._batch.new_job_spark_view()

    def _initialize_services(self) -> None:
        self._file_properties_service = self._batch.file_properties_service
        self._context_properties_service = self._batch.context_service_for(self._batch_process_date_arg)
        self._edpspark_service = EdpSparkService(self._spark)

    def _log_initial_info(self) -> None:
        self._application_id = f"{self._batch.run_name}:{self._target_table.table_id}"
        super()._log_initial_info()

    def handle_postwrite(self) -> None:
        # OracleService re-downloads the wallet into /tmp/prod/wallet on every connection; serialise across threads.
        with self._batch.postwrite_lock:
            super().handle_postwrite()

    def tear_down(self) -> None:
        self._end_time = datetime.now(self._local_tz)
        self._context_properties_service.log_job_end(
            self._application_id,
            self._end_time,
            self._run_status,
            self._source_df_count,
            self._target_df_count,
            self._error_message,
            self._increment_value
        )
        self._logger.info(f"JOB ENDED WITH STATUS: {self._run_status}")
        self._logger.info(f"JOB END TIME: {self._end_time.strftime('%Y-%m-%d %H:%M:%S')}")
        # No pool close and no spark.stop(): the batch runner does both once, after the last table.


class BatchRunner:
    """Runs delta + postprocess for a list of ingestion tables inside one Spark session."""

    WATCHDOG_INTERVAL_SECONDS = 15.0
    SECONDS_PER_MINUTE = 60          # class attributes so the tests can shorten the time limits

    def __init__(self, job_names: Optional[List[str]], process_date_arg: str, properties_file: str,
                 delta_job_loaders: Dict[str, Callable[[], type]], postprocess_job_loader: Callable[[], type],
                 threads: int = 1, project_id: Optional[str] = None, part: int = 1, parts: int = 1,
                 exclude_table_ids: Optional[Set[int]] = None, max_run_minutes: Optional[int] = None,
                 table_timeout_minutes: Optional[int] = None, ingestion_version: Optional[str] = None,
                 postprocess_only: bool = False, clean_failed_slice: bool = False,
                 clean_only: bool = False, job_dates: Optional[Dict[str, str]] = None) -> None:
        self.job_dates = dict(job_dates) if job_dates else None     # --job-dates: base job name -> its load_dt
        self.job_names = list(self.job_dates) if self.job_dates else job_names
        self.postprocess_only = postprocess_only
        self.clean_failed_slice = clean_failed_slice
        self.clean_only = clean_only
        self.cleanup: List[Dict[str, Any]] = []
        self.project_id = project_id
        self.part, self.parts = part, parts
        self.exclude_table_ids = set(exclude_table_ids or ())
        self.process_date_arg = process_date_arg
        self.process_date = datetime.strptime(process_date_arg, _PROCESS_DATE_FORMAT)
        self.properties_file = properties_file
        self.delta_job_loaders = delta_job_loaders          # version -> loader; only the run's version is loaded
        self.postprocess_job_loader = postprocess_job_loader
        self.requested_version = ingestion_version
        self.ingestion_version: Optional[str] = None
        self.delta_job_class: Optional[type] = None
        self.postprocess_job_class: Optional[type] = None
        self.threads = max(1, threads)
        self.max_run_minutes = max_run_minutes
        self.table_timeout_minutes = table_timeout_minutes
        self.postwrite_lock = threading.Lock()

        self.spark: Optional[SparkSession] = None
        self.logger: Optional[EdpSparkLogger] = None
        self.run_name: Optional[str] = None
        self.file_properties_service: Optional[FilePropertiesService] = None
        self.context_service: Optional[_SharedContextService] = None
        self._context_service_impl: Optional[ContextPropertiesService] = None
        self._baseline_conf: Dict[str, str] = {}
        self.tables: List[BatchTable] = []
        self.plan: Dict[str, Any] = {}
        self._started_at = 0.0
        self._timed_steps: Dict[str, float] = {}       # job group -> start of its delta / full-load step
        self._cancelled: Set[str] = set()
        self._steps_lock = threading.Lock()
        self._stop_watchdog = threading.Event()
        self._watchdog: Optional[threading.Thread] = None

    # ---- session and shared services -------------------------------------------------------------------------
    def start(self) -> None:
        self._started_at = time.time()
        self.spark = SparkSession.builder.appName(f"edp-batch-ingestion-{BATCH_RUNNER_VERSION}").enableHiveSupport().getOrCreate()
        self.logger = EdpSparkLogger(self.spark, "edp_batch_runner")
        self.run_name = self.spark.sparkContext._conf.get(_RUN_NAME_KEY, self.spark.sparkContext.applicationId)

        self.file_properties_service = FilePropertiesService(self.spark, SparkFiles.get(self.properties_file))
        self._context_service_impl = ContextPropertiesService(self.file_properties_service, self.spark, self.process_date)
        if self.threads > 2:
            self._context_service_impl.close()
            self._context_service_impl.create_pool(min_size=1, max_size=self.threads + 1)
        self.context_service = _SharedContextService(self._context_service_impl)

        # The version decides the job class (and so where EDP_ROW_HASH is built): settled before the first table.
        self.ingestion_version = self._resolve_ingestion_version()
        self.delta_job_class = self.delta_job_loaders[self.ingestion_version]()
        self.postprocess_job_class = self.postprocess_job_loader()

        if self.clean_only:
            self.tables = []
            self._clean_slices(self.job_names)
        else:
            self.tables = (self._plan_project() if self.project_id else
                           [BatchTable(j, process_date_arg=(self.job_dates or {}).get(j)) for j in self.job_names])
        if self.clean_failed_slice:
            complete = self._clean_slices([t.job_name for t in self.tables])
            self.tables = [t for t in self.tables if t.job_name not in complete]   # already whole: not re-made
        if self.postprocess_only and self.tables:
            self._preflight_postprocess_only()
        self._baseline_conf = self._edpspark_conf()
        self.logger.info(f"BATCH RUNNER {BATCH_RUNNER_VERSION} RUN: {self.run_name} PROCESS DATE: {self.process_date_arg} "
                         f"MODE: {self.mode.upper()} "
                         f"INGESTION VERSION: {self.ingestion_version} ({self.delta_job_class.__name__}) "
                         f"TABLES: {len(self.tables)} THREADS: {self.threads} MAX RUN MINUTES: {self.max_run_minutes} "
                         f"TABLE TIMEOUT MINUTES: {self.table_timeout_minutes}")
        if self.table_timeout_minutes:
            self._watchdog = threading.Thread(target=self._watch_steps, name="edp-batch-watchdog", daemon=True)
            self._watchdog.start()

    @property
    def mode(self) -> str:
        if self.clean_only:
            return "clean-only"
        if self.postprocess_only:
            return "postprocess-only" + (" + clean-failed-slice" if self.clean_failed_slice else "")
        return "delta+postprocess"

    def stop(self) -> None:
        self._stop_watchdog.set()
        if self._context_service_impl is not None:
            self._context_service_impl.close()
        if self.spark is not None:
            self.spark.stop()

    def context_service_for(self, process_date_arg: str) -> _SharedContextService:
        """The shared service for the run's date; for another date (--job-dates) a shallow copy that resolves the
        sourcing READ_START/END_DATE (TRANSACTION_DATE) with that date. The copy shares the session pool, logger and
        properties; only _process_date differs, so no table's date can leak into another's."""
        if process_date_arg == self.process_date_arg:
            return self.context_service
        view = copy.copy(self._context_service_impl)
        view._process_date = datetime.strptime(process_date_arg, _PROCESS_DATE_FORMAT)
        return _SharedContextService(view)

    def table_date(self, table: BatchTable) -> str:
        return table.process_date_arg or self.process_date_arg

    def new_job_spark_view(self) -> _JobSparkSessionView:
        conf = SparkConf(loadDefaults=False)
        conf.setAll(self.spark.sparkContext.getConf().getAll())
        return _JobSparkSessionView(self.spark, conf)

    def _edpspark_conf(self) -> Dict[str, str]:
        return {k: v for k, v in self.spark.sparkContext.getConf().getAll() if k.startswith("edpspark.")}

    def _check_isolation(self, job_name: str) -> None:
        if self._edpspark_conf() != self._baseline_conf:
            raise BatchIsolationError(f"SHARED SPARK CONFIGURATION CHANGED AFTER {job_name}")

    # ---- ingestion version -----------------------------------------------------------------------------------
    def _resolve_ingestion_version(self) -> str:
        """--project: the group's cfg value (an --ingestion-version given as well must equal it).
        --jobs: --ingestion-version, which must equal the cfg value of every project that has one."""
        catalog = BatchCatalog(self._context_service_impl.pool)
        projects = [self.project_id] if self.project_id else sorted({j.split(".")[0] for j in self.job_names})
        configured = {}
        for project in projects:
            try:
                configured[project] = catalog.ingestion_version(project)
            except Exception as e:
                raise BatchVersionError(f"CANNOT READ THE INGESTION_VERSION OF {project}: {e}") from e

        if self.project_id:
            version = configured[self.project_id]
            if version is None:
                raise BatchVersionError(f"NO INGESTION_VERSION FOR PROJECT {self.project_id} IN EDP_BATCH_GROUP_CFG")
            if self.requested_version is not None and self.requested_version != version:
                raise BatchVersionError(f"--ingestion-version {self.requested_version} CONTRADICTS "
                                        f"EDP_BATCH_GROUP_CFG ({self.project_id}: {version})")
        else:
            version = self.requested_version
            wrong = {p: v for p, v in configured.items() if v is not None and v != version}
            if wrong:
                raise BatchVersionError(f"--ingestion-version {version} CONTRADICTS EDP_BATCH_GROUP_CFG: {wrong}")

        if version not in self.delta_job_loaders:
            raise BatchVersionError(f"UNKNOWN INGESTION VERSION {version!r} (known: {sorted(self.delta_job_loaders)})")
        return version

    # ---- preflight (--postprocess-only) -----------------------------------------------------------------------
    def _slice_entries(self, uri: str) -> Optional[List[Any]]:
        """(name, is_file) of the direct children of a storage folder, through Spark's Hadoop file system;
        None when the folder does not exist."""
        jvm = self.spark._jvm
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(self.spark._jsc.hadoopConfiguration())
        if not fs.exists(path):
            return None
        return [(s.getPath().getName(), bool(s.isFile())) for s in fs.listStatus(path)]

    # ---- cleanup (--clean-failed-slice / --clean-only) ---------------------------------------------------------
    def _slice_tree(self, uri: str) -> Optional[List[Any]]:
        """(path relative to the slice, is_file, size) of everything under a slice folder, folders included, through
        Spark's Hadoop file system (it lists the 0-byte _temporary/ markers DBMS_CLOUD hides); None when the folder
        does not exist."""
        jvm = self.spark._jvm
        root = jvm.org.apache.hadoop.fs.Path(uri)
        fs = root.getFileSystem(self.spark._jsc.hadoopConfiguration())
        if not fs.exists(root):
            return None
        tree, todo = [], [(root, "")]
        while todo:
            folder, prefix = todo.pop()
            for status in fs.listStatus(folder):
                rel = prefix + status.getPath().getName()
                tree.append((rel, bool(status.isFile()), int(status.getLen())))
                if not status.isFile():
                    todo.append((status.getPath(), rel + "/"))
        return tree

    def _remove(self, slice_uri_: str, plan: Dict[str, Any], day: str) -> None:
        """Copies plan["quarantine"] to quarantine/autobf/<day>/ (size checked), then deletes plan["delete"]; every
        path stays inside the slice folder."""
        jvm = self.spark._jvm
        hconf = self.spark._jsc.hadoopConfiguration()
        fs = jvm.org.apache.hadoop.fs.Path(slice_uri_).getFileSystem(hconf)
        for rel, size in plan["quarantine"]:
            source = jvm.org.apache.hadoop.fs.Path(f"{slice_uri_}/{rel}")
            target = jvm.org.apache.hadoop.fs.Path(quarantine_uri(f"{slice_uri_}/{rel}", day))
            if not jvm.org.apache.hadoop.fs.FileUtil.copy(fs, source, fs, target, False, hconf):
                raise BatchCleanupError(f"quarantine copy failed: {slice_uri_}/{rel}")
            copied = int(fs.getFileStatus(target).getLen())
            if copied != size:
                raise BatchCleanupError(f"quarantine copy of {slice_uri_}/{rel} has {copied} bytes, not {size}")
        for rel in plan["delete"]:
            if not rel or rel.startswith(("/", ".")) or ".." in rel.split("/"):
                raise BatchCleanupError(f"refusing to delete {rel!r} in {slice_uri_}")
            fs.delete(jvm.org.apache.hadoop.fs.Path(f"{slice_uri_}/{rel}"), True)

    def _clean_slices(self, job_names: List[str]) -> Set[str]:
        """Cleans the process date's slice of each job; returns the jobs whose slice is already complete. Every slice
        is listed and planned (and any refusal raised) before the first delete."""
        catalog = BatchCatalog(self._context_service_impl.pool)
        day = datetime.now().strftime("%Y%m%d")
        planned = []
        for job_name in job_names:
            project_id, schema_name, table_name = job_name.split(".")
            rows = catalog.table_storage(project_id, schema_name, table_name)
            if len(rows) != 1:
                raise BatchCleanupError(f"CLEANUP REFUSED, NOTHING DELETED: {job_name} needs one active INGESTION "
                                        f"row (found {len(rows)})")
            uri = slice_uri(rows[0], self.process_date_arg)
            tree = self._slice_tree(uri)
            planned.append((job_name, uri, tree, cleanup_plan(tree)))
        refused = {job: plan["refuse"] for job, _, _, plan in planned if plan["refuse"]}
        if refused:
            raise BatchCleanupError(f"CLEANUP REFUSED, NOTHING DELETED: {json.dumps(refused)}")
        for job_name, uri, tree, plan in planned:
            record = {"job": job_name, "slice": uri, "state": plan["state"],
                      "quarantine": [rel for rel, _ in plan["quarantine"]], "deleted": plan["delete"]}
            self.logger.info(f"BATCH CLEANUP PLAN: {json.dumps({**record, 'listing': tree}, default=str)}")
            self._remove(uri, plan, day)
            self.cleanup.append(record)
            self.logger.info(f"BATCH CLEANUP DONE: {job_name} state {plan['state']} removed {len(plan['delete'])} "
                             f"path(s), quarantined {len(plan['quarantine'])} file(s)")
        return {job for job, _, _, plan in planned if plan["state"] == "COMPLETE"}

    def _preflight_postprocess_only(self) -> None:
        catalog = BatchCatalog(self._context_service_impl.pool)
        failures, checked = {}, []
        for table in self.tables:
            project_id, schema_name, table_name = table.job_name.split(".")
            base = catalog.table_storage(project_id, schema_name, table_name)
            delta = catalog.table_storage(project_id, schema_name, table_name + "_DELTA")
            if len(base) != 1 or len(delta) != 1:
                failures[table.job_name] = [f"needs one active INGESTION row for the base job and its _DELTA job "
                                            f"(found {len(base)} and {len(delta)})"]
                continue
            date = self.table_date(table)
            target_uri, delta_uri = slice_uri(base[0], date), slice_uri(delta[0], date)
            target_entries, delta_entries = self._slice_entries(target_uri), self._slice_entries(delta_uri)
            problems = slice_problems(target_entries, delta_entries)
            checked.append({"job": table.job_name, "process_date": date, "target": target_uri, "delta": delta_uri,
                            "target_entries": len(target_entries or []), "delta_entries": len(delta_entries or []),
                            "problems": problems})
            if problems:
                failures[table.job_name] = problems
        self.plan = {"mode": "postprocess-only",
                     "process_date": "per table" if self.job_dates else self.process_date_arg, "preflight": checked}
        self.logger.info(f"BATCH PREFLIGHT: {json.dumps(self.plan, default=str)}")
        if failures:
            raise BatchPreflightError(f"POSTPROCESS-ONLY PREFLIGHT FAILED, NO TABLE STARTED: {json.dumps(failures)}")

    # ---- plan (--project) ------------------------------------------------------------------------------------
    def _plan_project(self) -> List[BatchTable]:
        catalog = BatchCatalog(self._context_service_impl.pool)
        rows = {}
        for row in catalog.project_tables(self.project_id):
            rows.setdefault(int(row["TABLE_ID"]), row)
        unknown = sorted(self.exclude_table_ids - set(rows))
        if unknown:
            self.logger.warn(f"EXCLUDED TABLE_IDS NOT IN PROJECT {self.project_id} (ignored): {unknown}")

        window_end = datetime.combine(self.process_date.date(), datetime.min.time())
        window_start = window_end - timedelta(days=TIMING_WINDOW_DAYS)
        delta_to_base = {int(r["DELTA_TABLE_ID"]): tid for tid, r in rows.items() if r["DELTA_TABLE_ID"] is not None}
        candidates = sorted(tid for tid in rows if tid not in self.exclude_table_ids)
        estimates = estimate_minutes(catalog.step_times(self.project_id, window_start, window_end),
                                     delta_to_base, set(candidates))
        known = [estimates[tid] for tid in candidates if tid in estimates]
        default = round(statistics.median(known), 2) if known else DEFAULT_TABLE_MINUTES

        tables = [BatchTable(job_name=f"{self.project_id}.{rows[tid]['SCHEMA_NAME']}.{rows[tid]['TABLE_NAME']}",
                             table_id=tid, has_delta=rows[tid]["DELTA_TABLE_ID"] is not None,
                             est_minutes=estimates.get(tid, default))
                  for tid in candidates]
        parts = build_parts(tables, self.parts)
        mine = parts[self.part - 1]
        self.plan = {
            "project_id": self.project_id, "part": f"{self.part}/{self.parts}", "fingerprint": plan_fingerprint(parts),
            "project_tables": len(rows), "excluded": sorted(self.exclude_table_ids & set(rows)),
            "excluded_unknown": unknown, "window": [str(window_start), str(window_end)],
            "no_history": [t for t in candidates if t not in estimates], "default_minutes": default,
            "parts": [{"part": i + 1, "tables": len(p), "est_minutes": round(sum(t.est_minutes for t in p), 1),
                       "table_ids": [t.table_id for t in p]} for i, p in enumerate(parts)],
            "this_part": [asdict(t) for t in mine],
        }
        self.logger.info(f"BATCH PLAN: {json.dumps(self.plan, default=str)}")
        return mine

    # ---- time limits -----------------------------------------------------------------------------------------
    def _deadline_passed(self) -> bool:
        return bool(self.max_run_minutes) and time.time() - self._started_at > self.max_run_minutes * self.SECONDS_PER_MINUTE

    def _watch_steps(self) -> None:
        """Cancels the Spark job group of a delta / full-load step that runs longer than --table-timeout-minutes.
        The postprocess is never cancelled: a successful delta always gets its postprocess (watermark rule)."""
        limit = self.table_timeout_minutes * self.SECONDS_PER_MINUTE
        while not self._stop_watchdog.wait(self.WATCHDOG_INTERVAL_SECONDS):
            now = time.time()
            with self._steps_lock:
                overdue = [g for g, started in self._timed_steps.items() if now - started > limit]
                new = [g for g in overdue if g not in self._cancelled]
                self._cancelled.update(overdue)
            for group in new:
                self.logger.error(f"TABLE TIMEOUT ({self.table_timeout_minutes} MIN): CANCELLING {group}")
            for group in overdue:   # repeated each round: a step between two Spark jobs is caught by the next round
                self.spark.sparkContext.cancelJobGroup(group)

    # ---- per table -------------------------------------------------------------------------------------------
    def _run_step(self, job_class: type, job_name: str, project_id: str, group: Optional[str] = None,
                  process_date_arg: Optional[str] = None) -> Dict[str, Any]:
        started = time.time()
        if group:
            with self._steps_lock:
                self._timed_steps[group] = started
        job = job_class(self, job_name, project_id, process_date_arg)
        status, error = "SUCCESS", None
        try:
            job.runjob()
        except Exception as e:
            status, error = "ERROR", str(e)
            self.logger.error(f"BATCH STEP FAILED: {job_name}: {e}\n{traceback.format_exc()}")
        finally:
            if group:
                with self._steps_lock:
                    self._timed_steps.pop(group, None)
        if group and group in self._cancelled and status == "ERROR":
            error = f"TABLE TIMEOUT ({self.table_timeout_minutes} MIN), CANCELLED: {error}"
        return {
            "job_name": job_name,
            "status": status,
            "audit_task_run_id": job._application_id if job._run_status is not None else None,
            "source_count": job._source_df_count,
            "target_count": job._target_df_count,
            "watermark_value": job._increment_value,
            "seconds": round(time.time() - started, 1),
            "error": error[:1000] if error else None,
        }

    def run_table(self, table: BatchTable) -> Dict[str, Any]:
        job_name = table.job_name
        result: Dict[str, Any] = {"table": job_name, "table_id": table.table_id, "est_minutes": table.est_minutes,
                                  "process_date": self.table_date(table)}
        if self._deadline_passed():
            result["status"] = "NOT_STARTED"
            result["error"] = f"run deadline of {self.max_run_minutes} min passed before the table started"
            self.logger.error(f"BATCH TABLE NOT STARTED (DEADLINE): {job_name}")
            return result

        project_id = job_name.split(".")[0]
        context = self.spark.sparkContext
        context.setJobGroup(job_name, f"{self.run_name} {job_name}", interruptOnCancel=True)
        if self.threads > 1:
            context.setLocalProperty("spark.scheduler.pool", job_name)
        timed = job_name if self.table_timeout_minutes else None

        if self.postprocess_only:
            # Re-makes the missed slice: the delta of this process date succeeded long ago (preflight checked its
            # files); its watermark belongs to the delta job and is not touched.
            result["postprocess"] = self._run_step(self.postprocess_job_class, job_name, project_id,
                                                   process_date_arg=self.table_date(table))
            result["status"] = result["postprocess"]["status"]
        elif table.has_delta:
            result["delta"] = self._run_step(self.delta_job_class, f"{job_name}_DELTA", project_id, timed)
            if result["delta"]["status"] == "SUCCESS":
                result["postprocess"] = self._run_step(self.postprocess_job_class, job_name, project_id)
            else:
                # Never leave a delta without its postprocess: no delta success -> watermark not advanced -> skip.
                result["postprocess"] = {"job_name": job_name, "status": "SKIPPED", "error": "delta did not succeed"}
            result["status"] = "SUCCESS" if result["postprocess"]["status"] == "SUCCESS" else "ERROR"
        else:
            # No active _DELTA row: the DI pipeline runs the ingestion job once with the base job name (full load).
            result["full_load"] = self._run_step(self.delta_job_class, job_name, project_id, timed)
            result["status"] = result["full_load"]["status"]
        self.logger.info(f"BATCH TABLE RESULT: {json.dumps(result, default=str)}")
        # Checked after the pair, so a delta is never left without its postprocess.
        self._check_isolation(job_name)
        return result

    def run(self) -> List[Dict[str, Any]]:
        if self.threads == 1:
            return [self.run_table(table) for table in self.tables]
        with ThreadPoolExecutor(max_workers=self.threads, thread_name_prefix="edp-batch") as pool:
            return list(pool.map(self.run_table, self.tables))


def _parse_part(value: str):
    try:
        k, n = (int(x) for x in value.split("/"))
    except ValueError:
        raise argparse.ArgumentTypeError(f"--part must be k/N, got {value!r}")
    if not 1 <= k <= n <= MAX_PARTS:
        raise argparse.ArgumentTypeError(f"--part needs 1 <= k <= N <= {MAX_PARTS}, got {value!r}")
    return k, n


def _parse_ids(value: str) -> Set[int]:
    try:
        return {int(x) for x in value.split(",") if x.strip()}
    except ValueError:
        raise argparse.ArgumentTypeError(f"--exclude-table-ids must be comma-separated TABLE_IDs, got {value!r}")


def parse_batch_arguments(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=f"EDPSPARK batch runner {BATCH_RUNNER_VERSION}")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--jobs", help="comma-separated base job names PROJECT_ID.SCHEMA.TABLE (the _DELTA job is derived)")
    source.add_argument("--project", help="PROJECT_ID: all its active ingestion tables (the launcher's query)")
    source.add_argument("--job-dates", help="with --postprocess-only: comma-separated PROJECT_ID.SCHEMA.TABLE=LOAD_DT, "
                                            "one missed slice per table, each with its own process date")
    parser.add_argument("--part", type=_parse_part, default=(1, 1), help="k/N with --project (default 1/1)")
    parser.add_argument("--exclude-table-ids", type=_parse_ids, default=set(),
                        help="base TABLE_IDs left to their per-table DI pipeline (with --project)")
    parser.add_argument("--process-date", help="YYYY-MM-DD-HH24-MI-SS (Etc/GMT-1); required except with --job-dates")
    parser.add_argument("--edp-properties-file", default="edp-default-properties.json")
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--max-run-minutes", type=int, default=None, help="no table starts after this many minutes")
    parser.add_argument("--table-timeout-minutes", type=int, default=None,
                        help="cancel a delta / full-load step running longer than this")
    parser.add_argument("--ingestion-version", choices=INGESTION_VERSIONS, default=None,
                        help="required with --jobs; with --project the cfg value is used (and must equal this)")
    parser.add_argument("--postprocess-only", action="store_true",
                        help="with --jobs: re-make the RAW slice of --process-date (the missed night) from its _DELTA "
                             "slice; no delta step")
    parser.add_argument("--clean-failed-slice", action="store_true",
                        help="with --postprocess-only: first remove the leftovers of the aborted commit from each slice")
    parser.add_argument("--clean-only", action="store_true",
                        help="with --jobs (base or _DELTA names): only remove the leftovers of the aborted commit")
    args = parser.parse_args(argv)

    args.job_names = None
    args.job_date_map = None
    if args.job_dates is not None:
        if not args.postprocess_only:
            parser.error("--job-dates needs --postprocess-only")
        if args.clean_failed_slice or args.clean_only:
            parser.error("--job-dates is not combined with the cleanup modes")
        if args.ingestion_version is None:
            parser.error("--job-dates needs --ingestion-version")
        if args.process_date is not None:
            parser.error("--job-dates carries the process dates; --process-date is not allowed with it")
        mapping = {}
        for item in (i.strip() for i in args.job_dates.split(",")):
            if not item:
                continue
            job_name, sep, date = (x.strip() for x in item.partition("="))
            if not sep or len(job_name.split(".")) != 3 or job_name.upper().endswith("_DELTA"):
                parser.error(f"invalid --job-dates entry (PROJECT_ID.SCHEMA.TABLE=LOAD_DT): {item!r}")
            try:
                datetime.strptime(date, _PROCESS_DATE_FORMAT)
            except ValueError:
                parser.error(f"invalid process date in --job-dates: {item!r}")
            if job_name in mapping:
                parser.error(f"{job_name} appears twice: one slice per table and run (its nights go in consecutive runs)")
            mapping[job_name] = date
        if not mapping:
            parser.error("--job-dates is empty")
        if not 1 <= args.threads <= MAX_THREADS:
            parser.error(f"--threads must be 1..{MAX_THREADS}")
        if args.table_timeout_minutes is not None:
            parser.error("--table-timeout-minutes does not apply to --postprocess-only (a postprocess is never cancelled)")
        if args.max_run_minutes is not None and args.max_run_minutes < 1:
            parser.error("--max-run-minutes must be >= 1")
        if args.part != (1, 1) or args.exclude_table_ids:
            parser.error("--part and --exclude-table-ids need --project")
        args.job_date_map = mapping
        args.job_names = list(mapping)
        args.process_date = max(mapping.values())   # run-level date (shared service, log line); tables use their own
        return args
    if args.process_date is None:
        parser.error("--process-date is required")
    if args.clean_failed_slice and not args.postprocess_only:
        parser.error("--clean-failed-slice needs --postprocess-only")
    if args.clean_only and (args.jobs is None or args.postprocess_only):
        parser.error("--clean-only needs --jobs and excludes --postprocess-only")
    if args.postprocess_only and args.jobs is None:
        parser.error("--postprocess-only needs --jobs")
    if args.postprocess_only and args.table_timeout_minutes is not None:
        parser.error("--table-timeout-minutes does not apply to --postprocess-only (a postprocess is never cancelled)")
    if args.jobs is not None and args.ingestion_version is None:
        parser.error("--jobs needs --ingestion-version")
    if args.jobs is not None:
        if args.part != (1, 1) or args.exclude_table_ids:
            parser.error("--part and --exclude-table-ids need --project")
        args.job_names = [j.strip() for j in args.jobs.split(",") if j.strip()]
        for job_name in args.job_names:
            if len(job_name.split(".")) != 3 or (job_name.upper().endswith("_DELTA") and not args.clean_only):
                parser.error(f"invalid base job name: {job_name}")
        if len(set(args.job_names)) != len(args.job_names):
            parser.error("duplicate job names")
    elif not args.project.strip() or "." in args.project:
        parser.error(f"invalid project: {args.project!r}")
    if not 1 <= args.threads <= MAX_THREADS:
        parser.error(f"--threads must be 1..{MAX_THREADS}")
    for name in ("max_run_minutes", "table_timeout_minutes"):
        if getattr(args, name) is not None and getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} must be >= 1")
    datetime.strptime(args.process_date, _PROCESS_DATE_FORMAT)
    return args


def run_batch(argv: Optional[List[str]] = None, delta_job_loaders: Dict[str, Callable[[], type]] = None,
              postprocess_job_loader: Callable[[], type] = None) -> List[Dict[str, Any]]:
    args = parse_batch_arguments(argv)
    runner = BatchRunner(args.job_names, args.process_date, args.edp_properties_file,
                         delta_job_loaders, postprocess_job_loader, args.threads,
                         project_id=args.project, part=args.part[0], parts=args.part[1],
                         exclude_table_ids=args.exclude_table_ids, max_run_minutes=args.max_run_minutes,
                         table_timeout_minutes=args.table_timeout_minutes, ingestion_version=args.ingestion_version,
                         postprocess_only=args.postprocess_only, clean_failed_slice=args.clean_failed_slice,
                         clean_only=args.clean_only, job_dates=args.job_date_map)
    try:
        runner.start()       # a version error raises here, before any table; the session is still stopped below
        results = runner.run()
    finally:
        runner.stop()

    summary = {
        "version": BATCH_RUNNER_VERSION,
        "mode": runner.mode,
        "ingestion_version": runner.ingestion_version,
        "run_name": runner.run_name,
        "process_date": "per table" if args.job_date_map else args.process_date,
        "plan": {k: v for k, v in runner.plan.items() if k != "this_part"},
        "tables": len(results),
        "succeeded": sum(1 for r in results if r["status"] == "SUCCESS"),
        "not_started": [r["table"] for r in results if r["status"] == "NOT_STARTED"],
        "cleanup": runner.cleanup,
        "results": results,
    }
    print("BATCH_SUMMARY " + json.dumps(summary, default=str), flush=True)
    failed = [r["table"] for r in results if r["status"] != "SUCCESS"]
    if failed:
        raise RuntimeError(f"BATCH FINISHED WITH {len(failed)} FAILED OR NOT STARTED TABLE(S): {failed}")
    return results
