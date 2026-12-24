"""Key count test: distinct MERGE keys in BASE vs the same key in the source table, every evening at 22:00 local.

When: in the evening of the load day, before the next night's loads (project DAGs from 00:00
local): BASE then holds the finished load of the night and does not change while it is counted.

Scope: the BASE tables whose MERGE ON key equals a PK / unique key / unique index of their
source table in CORE (CORE standby) or ERP (ERPDB); surrogate keys of BASE are left out. List: edp_key_count_test_tables.py.

1. check_dwh       ETLUSER.EDP_MERGE_AUDIT: which listed BASE tables have a SUCCESS row since 00:00 local
                   today (as edp_service_dashboard). No waiting: tables without one are not counted (status NOT_LOADED).
2. plan            Per table the time its source was read by tonight's ingestion: earliest START_TIME of today's
                   SUCCESS runs of the RAW job and its _DELTA job (ETLUSER.EDP_JOB_AUDIT, local time). Mode
                   as_of_ingestion counts the source AS OF that time, so BASE and source describe the same moment.
                   Where the source login has no FLASHBACK, for every table with a creation date on both sides both count only keys whose CREATION_DATE
                   (other columns: CUTOFF_COLUMN) is NULL or before that time (mode_used 'created'); keys deleted
                   at the source after the read still show as a difference. Tables without one (NO_CUTOFF) are
                   counted live (AS OF tried first) and judged with the tolerance.
                   Source filters: a table whose ingestion has an active edpspark.source_filter
                   (SOURCE_FILTER in the table list, e.g. CREATION_DATE >= 2023-01-01) is counted on both sides only
                   for the rows passing that filter.
                   BASE counts only rows not flagged IS_DELETED = 'Y'; HISTORY_FROM_2023 tables (BASE
                   history starts 2023) count keys created from 2023 on, both sides; NOT_COMPARED tables are left out.
3. count tasks    One task per table of 50M rows or more (big_<schema>__<table>), the smaller tables of each source
                   system in groups (core_group_01..08, erp_group_01..02, about the same row total each; layout fixed
                   by the table list, task_layout). Up to 8 count tasks run at once, largest first (priority). Each
                   task counts the BASE side (PROD ADW, connection edp_prd_airflow, thin) in a thread while the source
                   side runs (/opt/realtime Python, thick: CORE through edp_prd_core_ro or the read-only CORE standby login
                   of /opt/realtime/.env, ERP through edp_prd_erp_ro), one session per side, READ ONLY, SELECT only.
                   Per table: rows, distinct keys, duplicate rows, NULL-key rows. Indexes: when a PK /
                   unique index covers exactly the key and its columns are NOT NULL, COUNT(*) over that index (no
                   GROUP BY); else an index fast full scan of the smallest index that holds the key; else a scan.
                   PARALLEL(4) above 20M rows (BASE) / 100M rows (ERP source; CORE counts serially, its standby
                   fails PARALLEL counts with ORA-12801; 3 h statement limit above 100M rows). A task writes the
                   result rows of its tables itself (status per table: PASS / WARN / FAIL / DUP_IN_BASE / ERROR /
                   NOT_LOADED, see edp_key_count_source.compare) into ETLUSER.EDP_KEY_COUNT_RESULT, so finished tasks
                   keep their results; the source counter saves after every table, so even a task stopped at its
                   time limit (groups 3 h, single tables 4 h) stores what it counted.
Lost sessions: a session that is gone (closed by the server, call timeout, network) is replaced for the next table;
a table that lost its session within 10 min is counted once more.
A scheduled run that starts more than 1 h after its time skips itself: it would overlap the night's loads (e.g. the
DAG was unpaused late: Airflow 3 then creates the missed run at once, even with catchup=False). Trigger by hand
for an extra run.
4. report          Reads the run's rows from the result table; fails when a table ends in a status of param fail_on
                   or has no row (NO_RESULT: its task failed before writing), naming the tables.
5. prune_results   Keeps only the rows of the last 7 runs in the result table; runs after the count
                   tasks, next to report (both are leaves, so a failed report still fails the run). Needs DELETE on
                   the table for AIRFLOW_EDP (infra/prod/db/key_count_test/02).

Params (trigger with config): mode as_of_ingestion | live, tol_abs (default 10 keys), tol_pct (default 0.1 %),
tables (list of BASE names, empty = all),
fail_on. Database objects and grants: infra/prod/db/key_count_test/01_key_count_test_prd.sql (ADMIN, user runs it).
PROD only, installed by infra/prod/setup_prod_vm.sh (phase dags). Created paused. 
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import tempfile
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, BaseHook, Param
from airflow.sdk.exceptions import AirflowSkipException

from edp_key_count_source import compare, counts, err_text, run_with_reconnect
from edp_key_count_test_tables import SOURCE_FILTER, SOURCE_ONLY_FILTER, TABLES as LISTED_TABLES

LOCAL = "Etc/GMT-1"
SCHEDULE = "0 22 * * *"          # 22:00 local: after the day's loads, done before the project DAGs start at 00:00
CONN_ID = "edp_prd_airflow"
CORE_CONN_ID = "edp_prd_core_ro"  # optional; without it the /opt/realtime/.env login is used
ERP_CONN_ID = "edp_prd_erp_ro"
DB_NAME = "EXAMPLEDB_EDPPROD"
RT_PYTHON = "/opt/realtime/.venv/bin/python"
RT_CLIENT_ENV = "/opt/realtime/client.env"
SOURCE_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "edp_key_count_source.py")
RESULT_TABLE = "ETLUSER.EDP_KEY_COUNT_RESULT"
RESULT_KEEP_RUNS = 7                  # keep only the rows of the last 7 runs
LATE_SCHEDULED_SKIP = timedelta(hours=1)   # a scheduled run starting later would overlap the night's loads
# Task layout: tables of BIG_ROWS and more each get a task of their own; the smaller ones of a source
# system are spread over GROUPS[system] tasks (balanced by rows, one session per side, one table after the other).
BIG_ROWS = 50_000_000
GROUPS = {"CORE": 8, "ERP": 2}
MAX_ACTIVE_TASKS = 8               # count tasks at once (each: 1 BASE + 1 source session, PARALLEL for the largest)
STMT_TIMEOUT_S = 90 * 60
GROUP_TIMEOUT_S = 3 * 3600         # task time limit of a group task
BIG_TIMEOUT_S = 4 * 3600           # task time limit of a single-table task
BASE_PX_ROWS = 20_000_000          # BASE tables above this many rows are counted with PARALLEL(BASE_PX_DOP)
BASE_PX_DOP = 4
# No FLASHBACK on ERP (EDPUSER) or CORE (AS OF = ORA-01031): both sides count only keys created before the ingestion
# read time, for every table of these systems that has the column on both sides.
CUTOFF_SYSTEMS = {"ERP", "CORE"}
CUTOFF_COLUMN_DEFAULT = "CREATION_DATE"
# CORE tables without a creation date on both sides: counted live, judged with the tolerance.
NO_CUTOFF = frozenset({"BASE_COMMON.BASE_BRANCH"})   # example; the real list comes from the dictionary
# Per table (BASE column, source column) when it is not CREATION_DATE on both sides, e.g. because BASE keeps the
# source date under another name. Example entry.
CUTOFF_COLUMN = {"BASE_COMMON.BASE_SOURCE": ("SRC_CREATION_DATE", "CREATION_DATE")}
SRC_PX_ROWS = 100_000_000          # source tables above this many (BASE) rows: PARALLEL(SRC_PX_DOP), longer timeout,
SRC_PX_DOP = 4                     # counted after the smaller ones so they cannot block them
SRC_NO_PX = {"CORE"}               # CORE standby: PARALLEL counts failed with ORA-12801, count serially
SRC_BIG_TIMEOUT_S = 3 * 3600

log = logging.getLogger(__name__)
# Not a 1:1 copy of the source, so a key count says nothing: left out of the test.
NOT_COMPARED = {
    "BASE_COMMON.DIM_EXAMPLE": "loads only rows whose parent exists in another dimension",
}
TABLES = [t for t in LISTED_TABLES if t["base"] not in NOT_COMPARED]
# BASE history starts in 2023: both sides count only keys created from 2023 on, on the table's cut-off column of
# each side. Tables whose SOURCE_FILTER already says so are not repeated here.
HISTORY_FROM = "2023-01-01"
HISTORY_FROM_2023 = frozenset({"BASE_FINANCE.BASE_GL_LEDGERS"})   # example
BY_BASE = {t["base"]: t for t in TABLES}
# Rows the DWH flagged as deleted at the source stay in BASE with IS_DELETED = 'Y': the BASE side counts
# only the others, in every BASE table that has the column.
DELETED_COLUMN = "IS_DELETED"
NOT_DELETED = "(IS_DELETED IS NULL OR IS_DELETED <> 'Y')"
HAS_COLUMN_SQL = ("select count(*) from all_tab_columns where owner = :o and table_name = :t and column_name = :c")

# Latest DWH audit per target since the cut-off (UTC); any SUCCESS since the cut-off counts (see edp_service_dashboard).
AUDIT_SQL = """
select lower(trim(target_table_name)),
       max(case when status = 'SUCCESS' then 1 else 0 end),
       max(status) keep (dense_rank last order by start_time_timestamp)
  from etluser.edp_merge_audit
 where start_time_timestamp >= to_timestamp(:since_utc, 'YYYY-MM-DD HH24:MI:SS')
 group by lower(trim(target_table_name))
"""

# Tonight's source read per RAW table: earliest start of today's SUCCESS runs of the RAW job and its _DELTA job.
# EDP_JOB_AUDIT times are Etc/GMT-1 (batch-runner batch_runner.py). One row per RAW schema.table.
READ_TIME_SQL = """
select upper(r.schema_name || '.' || r.table_name),
       to_char(min(a.start_time), 'YYYY-MM-DD HH24:MI:SS')
  from etluser.edp_job_registry r
  join etluser.edp_job_registry j
    on j.schema_name = r.schema_name and j.table_name in (r.table_name, r.table_name || '_DELTA')
   and j.table_type = 'INGESTION' and j.is_active = 'Y'
  join etluser.edp_job_audit a on a.table_id = j.table_id
 where r.table_id in (select column_value from table(sys.odcinumberlist({ids})))
   and a.run_status = 'SUCCESS'
   and a.start_time >= to_date(:day, 'YYYY-MM-DD') - 1 + 18 / 24
 group by upper(r.schema_name || '.' || r.table_name)
"""

INSERT_SQL = f"""
insert into {RESULT_TABLE} (run_id, run_day, base_table, source_system, source_table, base_key, source_key, mode_used,
  source_as_of, base_rows, base_distinct, base_dup_rows, base_null_key_rows, src_rows, src_distinct, src_dup_rows,
  src_null_key_rows, key_diff, status, note, base_secs, src_secs, created_at)
values (:run_id, to_date(:run_day, 'YYYY-MM-DD'), :base_table, :source_system, :source_table, :base_key, :source_key,
  :mode_used, to_date(:source_as_of, 'YYYY-MM-DD HH24:MI:SS'), :base_rows, :base_distinct, :base_dup_rows,
  :base_null_key_rows, :src_rows, :src_distinct, :src_dup_rows, :src_null_key_rows, :key_diff, :status, :note,
  :base_secs, :src_secs, systimestamp)
"""


def largest_first(names) -> list[str]:
    """Largest tables first (BASE row statistics), so the sessions of a task end at about the same time."""
    return sorted(names, key=lambda n: -(BY_BASE[n]["base_rows_stats"] or 0))


def cutoff_for(name: str, as_of: dict, side: str = "source") -> tuple[str | None, str | None]:
    """(cut-off time, column of that side: 'base' or 'source') for tables of a CUTOFF_SYSTEMS source with a read time
    today, else (None, None)."""
    t = BY_BASE[name]
    if t["source_system"] not in CUTOFF_SYSTEMS or name in NO_CUTOFF or not (as_of or {}).get(name):
        return None, None
    base_col, src_col = CUTOFF_COLUMN.get(name, (CUTOFF_COLUMN_DEFAULT, CUTOFF_COLUMN_DEFAULT))
    return as_of[name], base_col if side == "base" else src_col


def small_first(names) -> list[str]:
    """Source side: smaller tables first, so a very large table (long count, may time out) cannot hold up the rest."""
    return list(reversed(largest_first(names)))


def late_scheduled(run_type, run_after, started) -> bool:
    """A scheduled run that started long after its time: created at once when the DAG is unpaused after 22:00.
    started is when the run began (dag_run.start_date), not the time of a sensor poke: a run that started on time
    and runs longer than LATE_SCHEDULED_SKIP is not late (the old sensor compared each poke time)."""
    kind = getattr(run_type, "value", run_type)
    return str(kind) == "scheduled" and started - run_after > LATE_SCHEDULED_SKIP


def _connect():
    """python-oracledb thin mode with Airflow's own PROD wallet (/opt/airflow/wallet); refuses another database."""
    import oracledb

    conn = BaseHook.get_connection(CONN_ID)
    extra = conn.extra_dejson
    db = oracledb.connect(user=conn.login, password=conn.password, dsn=extra["dsn"], config_dir=extra["config_dir"],
                          wallet_location=extra["wallet_location"], wallet_password=extra["wallet_password"])
    db.module, db.client_identifier = "edp_key_count_test", "edp_key_count_test"
    with db.cursor() as cur:
        cur.execute("select sys_context('USERENV', 'DB_NAME') from dual")
        found = cur.fetchone()[0]
    if found != DB_NAME:
        db.close()
        raise RuntimeError(f"{CONN_ID} points at {found}, not the PROD database {DB_NAME}")
    return db


def selected(params) -> list[dict]:
    wanted = {x.upper() for x in (params or {}).get("tables") or []}
    unknown = wanted - set(BY_BASE)
    if unknown:
        raise ValueError("not in the key count list: " + ", ".join(sorted(unknown)))
    return [t for t in TABLES if not wanted or t["base"] in wanted]


def _slot(dag_run):
    return pendulum.instance(dag_run.run_after).in_timezone(LOCAL)


def check_dwh(dag_run=None, params=None, **_) -> list[str]:
    """BASE tables of the selection without a DWH SUCCESS since 00:00 local of the run day (not counted)."""
    slot = _slot(dag_run)
    started = pendulum.instance(dag_run.start_date) if getattr(dag_run, "start_date", None) else pendulum.now(LOCAL)
    if late_scheduled(dag_run.run_type, slot, started):
        raise AirflowSkipException(f"scheduled run for {slot} started late (DAG unpaused after its time): skipped")
    since_utc = slot.start_of("day").in_timezone("UTC").format("YYYY-MM-DD HH:mm:ss")
    tables = selected(params)
    with _connect() as db, db.cursor() as cur:
        cur.execute(AUDIT_SQL, since_utc=since_utc)
        seen = {name: ok for name, ok, _last in cur.fetchall()}
    late = sorted(t["base"] for t in tables if not seen.get(t["dwh_target"]))
    if late:
        log.info("%d of %d BASE tables not loaded since %s UTC: %s", len(late), len(tables), since_utc,
                 ", ".join(late[:40]))
    return late


def plan(ti=None, dag_run=None, params=None, **_) -> dict:
    """Which tables to count (selected and loaded) and, for mode as_of_ingestion, the source read time of each."""
    late = set(ti.xcom_pull(task_ids="check_dwh") or [])
    tables = [t for t in selected(params) if t["base"] not in late]
    as_of = {}
    if params.get("mode", "as_of_ingestion") == "as_of_ingestion" and tables:
        ids = ",".join(str(int(i)) for i in sorted({t["ingestion_table_id"] for t in tables}))
        with _connect() as db, db.cursor() as cur:
            cur.execute(READ_TIME_SQL.format(ids=ids), day=_slot(dag_run).format("YYYY-MM-DD"))
            read = dict(cur.fetchall())
        as_of = {t["base"]: read.get(t["raw"]) for t in tables}
    return {"count": [t["base"] for t in tables], "late": sorted(late), "as_of": as_of}


def _source_login(system: str) -> tuple[dict, dict]:
    """(spec fields, child environment). Passwords only go to the child's environment, never into a file."""
    env = dict(os.environ)
    conn_id = CORE_CONN_ID if system == "CORE" else ERP_CONN_ID
    try:
        conn = BaseHook.get_connection(conn_id)
    except Exception:  # noqa: BLE001 - the connection is optional for CORE
        if system == "ERP":
            raise
        return {}, env
    extra = conn.extra_dejson
    dsn = extra.get("dsn") or f"{conn.host}:{conn.port}/{conn.schema}"
    env["KCT_SRC_PASSWORD"] = conn.password
    return {"user": conn.login, "dsn": dsn, "client_lib": extra.get("client_lib"),
            "config_dir": extra.get("config_dir")}, env


def task_id_for(base: str) -> str:
    return "big_" + base.lower().replace(".", "__")


def task_layout(tables=None) -> dict[str, list[str]]:
    """task id -> BASE tables. Fixed by the table list (same tasks every run): one task per table of BIG_ROWS rows or
    more, the rest of each source system in GROUPS[system] groups of about the same row total."""
    tables = TABLES if tables is None else tables
    layout = {}
    for system, n in GROUPS.items():
        mine = [t for t in tables if t["source_system"] == system]
        for t in sorted(mine, key=lambda t: -(t["base_rows_stats"] or 0)):
            if (t["base_rows_stats"] or 0) >= BIG_ROWS:
                layout[task_id_for(t["base"])] = [t["base"]]
        buckets = [[0, []] for _ in range(n)]
        for t in sorted((t for t in mine if (t["base_rows_stats"] or 0) < BIG_ROWS),
                        key=lambda t: (-(t["base_rows_stats"] or 0), t["base"])):
            b = min(buckets, key=lambda x: x[0])
            b[0] += t["base_rows_stats"] or 0
            b[1].append(t["base"])
        for i, (_, names) in enumerate(buckets, 1):
            if names:
                layout[f"{system.lower()}_group_{i:02d}"] = names
    return layout


def has_column(cur, table: str, column: str) -> bool:
    owner, name = table.upper().split(".")
    cur.execute(HAS_COLUMN_SQL, o=owner, t=name, c=column)
    return cur.fetchone()[0] > 0


def history_filter(name: str, side: str) -> str | None:
    """CREATION_DATE (the side's cut-off column) >= HISTORY_FROM for HISTORY_FROM_2023 tables, else None."""
    if name not in HISTORY_FROM_2023:
        return None
    base_col, src_col = CUTOFF_COLUMN.get(name, (CUTOFF_COLUMN_DEFAULT, CUTOFF_COLUMN_DEFAULT))
    return f"{base_col if side == 'base' else src_col} >= TO_DATE('{HISTORY_FROM}', 'YYYY-MM-DD')"


def _joined(parts) -> str | None:
    parts = [x for x in parts if x]
    if len(parts) == 1:
        return parts[0]
    return " AND ".join(f"({x})" for x in parts) if parts else None


def source_filter(name: str) -> str | None:
    """Row filter of the source side: the table's source filter, its source-only filter and the 2023 history start."""
    return _joined([SOURCE_FILTER.get(name), SOURCE_ONLY_FILTER.get(name), history_filter(name, "source")])


def base_filter(name: str, deleted_column: bool) -> str | None:
    """Row filter of the BASE side: source filter, 2023 history start and, where BASE has IS_DELETED, only rows not
    deleted."""
    return _joined([SOURCE_FILTER.get(name), history_filter(name, "base"), NOT_DELETED if deleted_column else None])


def _count_base_table(cur, name, big, cut, col) -> dict:
    deleted = has_column(cur, name, DELETED_COLUMN)
    r = counts(cur, name, BY_BASE[name]["base_key"], parallel=BASE_PX_DOP if big else None,
               cutoff=cut, cutoff_col=col, use_index=True, source_filter=base_filter(name, deleted))
    r["deleted_excluded"] = deleted
    return r


def _count_base(names, as_of) -> dict:
    """BASE side of one task: one session, the tables one after the other, over the key's index where there is one."""
    state = {}

    def cursor():
        if "cur" not in state:
            db = _connect()
            db.call_timeout = STMT_TIMEOUT_S * 1000
            state["db"], state["cur"] = db, db.cursor()
            state["cur"].execute("set transaction read only")
        return state["cur"]

    def drop():
        db = state.pop("db", None)
        state.pop("cur", None)
        if db is not None:
            try:
                db.close()
            except Exception:  # noqa: BLE001 - the session is already gone
                pass

    res = {}
    try:
        for name in names:
            big = (BY_BASE[name]["base_rows_stats"] or 0) > BASE_PX_ROWS
            cut, col = cutoff_for(name, as_of, "base")
            try:
                res[name] = run_with_reconnect(cursor, drop, lambda cur: _count_base_table(cur, name, big, cut, col))
            except Exception as exc:  # noqa: BLE001
                res[name] = {"error": err_text(exc)}
            log.info("BASE %s %s", name, res[name])
    finally:
        if "db" in state:
            try:
                state["db"].rollback()
            except Exception:  # noqa: BLE001
                pass
        drop()
    return res


def _count_source(system: str, names, as_of, budget_s: int) -> dict:
    """Source side of one task: the counter script with the /opt/realtime Python (thick client), one session.
    Its out.json is rewritten after every table, so a run stopped at the time limit keeps what it counted."""
    tables = []
    for n in names:
        big = (BY_BASE[n]["base_rows_stats"] or 0) > SRC_PX_ROWS
        cut, col = cutoff_for(n, as_of, "source")
        tables.append({"base": n, "source": BY_BASE[n]["source"], "source_key": BY_BASE[n]["source_key"],
                       "as_of": None if cut else as_of.get(n), "cutoff": cut, "cutoff_col": col,
                       "source_filter": source_filter(n),
                       "parallel": SRC_PX_DOP if big and system not in SRC_NO_PX else None,
                       "call_timeout_s": SRC_BIG_TIMEOUT_S if big else STMT_TIMEOUT_S})
    login, env = _source_login(system)
    with tempfile.TemporaryDirectory(prefix="kct_") as tmp:
        spec, out = os.path.join(tmp, "spec.json"), os.path.join(tmp, "out.json")
        with open(spec, "w") as fh:
            json.dump({"system": system, **login, "call_timeout_s": STMT_TIMEOUT_S, "budget_s": budget_s,
                       "workers": 1, "use_index": True, "tables": tables}, fh)
        cmd = f"set -a; . {RT_CLIENT_ENV}; set +a; exec {RT_PYTHON} {SOURCE_SCRIPT} {spec} {out}"
        why = None
        try:
            proc = subprocess.run(["bash", "-c", cmd], env=env, cwd=tmp, capture_output=True, text=True,
                                  timeout=budget_s + 600)
            log.info("source counter (%s) output:\n%s", system, proc.stdout[-20000:])
            if proc.returncode != 0:
                why = f"source counter failed ({proc.returncode}): {proc.stderr[-300:]}"
        except subprocess.TimeoutExpired:
            why = "source counter stopped at the task time limit"
        res = {}
        if os.path.exists(out):
            with open(out) as fh:
                res = json.load(fh)["results"]
    for n in names:
        res.setdefault(n, {"error": why or "source counter returned no result"})
    return res


def count_tables(names=None, ti=None, dag_run=None, params=None, **_) -> dict:
    """One count task: BASE (in a thread) and source side at the same time, then status and result rows for its
    tables straight into the result table (one INSERT per task, so finished tasks keep their results)."""
    from concurrent.futures import ThreadPoolExecutor

    p = ti.xcom_pull(task_ids="plan")
    if p is None:
        raise AirflowSkipException("plan did not run (skipped or failed): nothing to count")
    wanted = {t["base"] for t in selected(params)}
    mine = [n for n in names if n in wanted]
    if not mine:
        raise AirflowSkipException("no selected table in this task")
    todo = [n for n in mine if n in set(p["count"])]
    big = len(names) == 1 and (BY_BASE[names[0]]["base_rows_stats"] or 0) >= BIG_ROWS
    budget = (BIG_TIMEOUT_S if big else GROUP_TIMEOUT_S) - 900
    base, src = {}, {}
    if todo:
        with ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(_count_base, todo, p["as_of"])
            try:
                src = _count_source(BY_BASE[todo[0]]["source_system"], small_first(todo), p["as_of"], budget)
            except Exception as exc:  # noqa: BLE001 - e.g. no login: every table gets the error, BASE still counts
                src = {n: {"error": "source side: " + err_text(exc, 250)} for n in todo}
            try:
                base = fut.result()
            except Exception as exc:  # noqa: BLE001 - e.g. ADW connection refused
                base = {n: {"error": "BASE side: " + err_text(exc, 250)} for n in todo}
    rows, summary = [], {}
    for n in mine:
        row = _result_row(BY_BASE[n], base.get(n), src.get(n), p, params, dag_run)
        summary.setdefault(row["status"], []).append(n)
        rows.append(row)
    with _connect() as db, db.cursor() as cur:
        cur.executemany(INSERT_SQL, rows)
        db.commit()
    log.info("key count test %s: %s", ti.task_id, {k: len(v) for k, v in summary.items()})
    return summary


def mode_used(s) -> str | None:
    """as_of | created (cut-off on a date column) | live; None when the source was not counted."""
    if not s or "error" in s:
        return None
    return "as_of" if s.get("as_of") else ("created" if s.get("cutoff") else "live")


def _result_row(t, b, s, p, params, dag_run) -> dict:
    n = t["base"]
    status, diff = compare(b, s, int(params.get("tol_abs", 0)), float(params.get("tol_pct", 0.0)),
                           loaded=n not in p["late"])
    notes = [x for x in ((b or {}).get("error"), (s or {}).get("error"), (s or {}).get("note")) if x]
    if params.get("mode", "as_of_ingestion") == "as_of_ingestion" and s and "error" not in s and not p["as_of"].get(n):
        notes.append("live count: no ingestion read time found today")
    if s and s.get("cutoff"):
        b_col, s_col = cutoff_for(n, p["as_of"], "base")[1], cutoff_for(n, p["as_of"], "source")[1]
        cols = s_col if b_col == s_col else f"{s_col} (BASE: {b_col})"
        notes.append(f"keys with {cols} before {s['cutoff']} (NULL included), both sides")
    if SOURCE_FILTER.get(n):
        notes.append(f"source filter on both sides: {SOURCE_FILTER[n]}")
    if SOURCE_ONLY_FILTER.get(n):
        notes.append(f"source only: {SOURCE_ONLY_FILTER[n]}")
    if n in HISTORY_FROM_2023:
        notes.append(f"keys created from {HISTORY_FROM} on, both sides (BASE history starts 2023)")
    if (b or {}).get("deleted_excluded"):
        notes.append("BASE without IS_DELETED = 'Y'")
    methods = [f"{side}: {x['method']}" for side, x in (("BASE", b), ("source", s)) if x and x.get("method")]
    if methods:
        notes.append(", ".join(methods))
    return {
        "run_id": dag_run.run_id[:200], "run_day": _slot(dag_run).format("YYYY-MM-DD"), "base_table": n,
        "source_system": t["source_system"], "source_table": t["source"], "base_key": ",".join(t["base_key"]),
        "source_key": ",".join(t["source_key"]),
        "mode_used": mode_used(s),
        "source_as_of": (s or {}).get("as_of") or (s or {}).get("cutoff"),
        **{f"base_{k}": (b or {}).get(v) for k, v in (("rows", "rows"), ("distinct", "distinct_keys"),
                                                      ("dup_rows", "dup_rows"), ("null_key_rows", "null_key_rows"))},
        **{f"src_{k}": (s or {}).get(v) for k, v in (("rows", "rows"), ("distinct", "distinct_keys"),
                                                     ("dup_rows", "dup_rows"), ("null_key_rows", "null_key_rows"))},
        "key_diff": diff, "status": status, "note": "; ".join(x for x in notes if x)[:1000] or None,
        "base_secs": (b or {}).get("secs"), "src_secs": (s or {}).get("secs")}


SUMMARY_SQL = f"select status, base_table from {RESULT_TABLE} where run_id = :run_id order by status, base_table"


def report(dag_run=None, params=None, **_) -> None:
    """Reads this run's rows from the result table (every count task wrote its own) and fails on fail_on statuses
    or on tables without a row (their task failed before writing)."""
    with _connect() as db, db.cursor() as cur:
        cur.execute(SUMMARY_SQL, run_id=dag_run.run_id[:200])
        found = cur.fetchall()
    summary = {}
    for status, name in found:
        summary.setdefault(status, []).append(name)
    missing = sorted({t["base"] for t in selected(params)} - {name for _, name in found})
    if missing:
        summary["NO_RESULT"] = missing
    for s, names in summary.items():
        log.info("%-11s %4d  %s", s, len(names), ", ".join(names[:60]))
    bad = {s: v for s, v in summary.items() if v and (s in params.get("fail_on", []) or s == "NO_RESULT")}
    if bad:
        raise RuntimeError("key count test: " + "; ".join(f"{s} {len(v)}: {', '.join(v[:30])}" for s, v in bad.items())
                           + f" (details: {RESULT_TABLE})")


PRUNE_SQL = f"""
delete from {RESULT_TABLE}
 where run_id not in (select run_id
                        from (select run_id, max(created_at) last_at from {RESULT_TABLE}
                               group by run_id order by last_at desc fetch first :keep rows only))
"""


def prune_results(**_) -> int:
    """Keeps the rows of the newest RESULT_KEEP_RUNS runs (by their last written row) and deletes the rest. Runs
    after report, also when report failed. Without the DELETE grant (ORA-01031) it only logs a warning."""
    with _connect() as db, db.cursor() as cur:
        try:
            cur.execute(PRUNE_SQL, keep=RESULT_KEEP_RUNS)
        except Exception as exc:
            if "ORA-01031" in str(exc):
                log.warning("result table not pruned, DELETE grant missing (infra/prod/db/key_count_test/02): %s",
                            err_text(exc))
                return 0
            raise
        deleted = cur.rowcount
        db.commit()
    log.info("result table: %d rows of older runs deleted, the last %d runs kept", deleted, RESULT_KEEP_RUNS)
    return deleted


with DAG(
    dag_id="edp_key_count_test",
    start_date=pendulum.datetime(2026, 12, 11, tz=LOCAL),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=MAX_ACTIVE_TASKS,
    is_paused_upon_creation=True,
    default_args={"owner": "edp", "retries": 0},
    params={
        "mode": Param("as_of_ingestion", enum=["as_of_ingestion", "live"]),
        # Tolerance: small differences are WARN, not FAIL (live counts, keys deleted at the source)
        "tol_abs": Param(10, type="integer", minimum=0),
        "tol_pct": Param(0.1, type="number", minimum=0),
        "tables": Param([], type="array"),
        "fail_on": Param(["FAIL", "DUP_IN_BASE", "ERROR"], type="array"),
    },
    tags=["edp", "quality", "key_count"],
):
    wait = PythonOperator(task_id="check_dwh", python_callable=check_dwh)
    planned = PythonOperator(task_id="plan", python_callable=plan)
    counters = []
    for task_id, names in task_layout().items():
        big = task_id.startswith("big_")
        rows = sum(BY_BASE[n]["base_rows_stats"] or 0 for n in names)
        counters.append(PythonOperator(
            task_id=task_id, python_callable=count_tables, op_kwargs={"names": names},
            execution_timeout=timedelta(seconds=BIG_TIMEOUT_S if big else GROUP_TIMEOUT_S),
            priority_weight=1 + rows // 1_000_000, weight_rule="absolute"))   # largest first
    done = PythonOperator(task_id="report", python_callable=report, trigger_rule="all_done")
    prune = PythonOperator(task_id="prune_results", python_callable=prune_results, trigger_rule="all_done")

    # report and prune_results are both leaves: the run state follows report (a leaf that succeeds after a failed
    # report once made a run 'success' although report failed)
    wait >> planned >> counters >> done
    counters >> prune
