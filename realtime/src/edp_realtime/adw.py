"""ADW side (stage 2): the LIVE_BASE objects and the apply step.

  LIVE_BASE.LIVE_<OWNER>_<TABLE>   append-only: every row image a committed cycle wrote to changes/, with
                                 EDP_RT_OP, EDP_RT_HASH, EDP_RT_CYCLE_ID, EDP_RT_READ_TIME (source SYSDATE)
                                 and EDP_RT_LOAD_TIME
  LIVE_BASE.RT_LOAD_LOG            one row per (table, cycle) applied. The rows and the log row are inserted in one
                                 transaction and the log's primary key refuses a second load of the same cycle,
                                 so apply can be repeated, run late, or catch up after an ADW outage
  LIVE_BASE.CUR_<OWNER>_<TABLE>    view: per key the newest version from LIVE or BASE (see cur_view_ddl)

apply runs as its own process after the cycle (rt-run), in thin mode with the ADW wallet: the cycle's process
is in thick mode for the source, and thick mode is process-wide.
"""
from __future__ import annotations

import csv
import io
import json
import logging
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal

import pyarrow.parquet as pq

from . import state
from .config import TableConfig
from .store import Store

log = logging.getLogger(__name__)

SCHEMA = "LIVE_BASE"
LOG_TABLE = "RT_LOAD_LOG"
SCHEMA_LOG_TABLE = "RT_SCHEMA_LOG"
CHAR_FACTOR, CHAR_MAX = 3, 32767     # source WE8MSWIN1252 (1 byte/char) -> ADW AL32UTF8 (up to 3 bytes/char)
META_COLUMNS = [                      # (name, type) after the source columns; EDP_RT_LOAD_TIME is set by ADW
    ("EDP_RT_OP", "VARCHAR2(1)"),
    ("EDP_RT_HASH", "VARCHAR2(32)"),
    ("EDP_RT_CYCLE_ID", "VARCHAR2(16)"),
    ("EDP_RT_READ_TIME", "DATE"),
]
INSERT_BATCH = 5_000
_CYCLE = re.compile(r"/changes/cycle=(\d{8}T\d{6}Z)/")


@dataclass(frozen=True)
class SourceColumn:
    """One row of the source's ALL_TAB_COLUMNS."""
    owner: str
    table: str
    column_id: int
    name: str
    data_type: str
    data_length: int
    precision: int | None
    scale: int | None


def load_source_columns(path: str) -> dict[str, list[SourceColumn]]:
    """CSV with OWNER,TABLE_NAME,COLUMN_ID,COLUMN_NAME,DATA_TYPE,DATA_LENGTH,DATA_PRECISION,DATA_SCALE
    (ALL_TAB_COLUMNS of the source) -> {OWNER.TABLE: columns in COLUMN_ID order}."""
    out: dict[str, list[SourceColumn]] = {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if not r.get("DATA_TYPE"):
                continue
            c = SourceColumn(r["OWNER"], r["TABLE_NAME"], int(r["COLUMN_ID"]), r["COLUMN_NAME"], r["DATA_TYPE"],
                             int(r["DATA_LENGTH"] or 0), int(r["DATA_PRECISION"]) if r["DATA_PRECISION"] else None,
                             int(r["DATA_SCALE"]) if r["DATA_SCALE"] else None)
            out.setdefault(f"{c.owner}.{c.table}", []).append(c)
    for cols in out.values():
        cols.sort(key=lambda c: c.column_id)
    return out


def live_type(c: SourceColumn) -> str:
    """ADW type of a source column in LIVE. Strings: source byte length x 3, capped at 32767 (house rule for
    net-new DWH tables; the source is single-byte, ADW is AL32UTF8). Numbers, dates, timestamps: native."""
    t = c.data_type.upper()
    if t in ("VARCHAR2", "VARCHAR", "CHAR", "NVARCHAR2", "NCHAR"):
        n = c.data_length * (2 if t.startswith("N") else 1)       # N* lengths are bytes in AL16UTF16
        return f"VARCHAR2({min(max(n, 1) * CHAR_FACTOR, CHAR_MAX)})"
    if t == "NUMBER":
        if c.precision is None:
            return "NUMBER" if c.scale is None else f"NUMBER(*,{c.scale})"
        return f"NUMBER({c.precision})" if not c.scale else f"NUMBER({c.precision},{c.scale})"
    if t == "FLOAT":
        return f"FLOAT({c.precision})" if c.precision else "FLOAT"
    if t == "DATE" or t.startswith("TIMESTAMP") or t in ("BINARY_FLOAT", "BINARY_DOUBLE"):
        return t
    raise ValueError(f"{c.owner}.{c.table}.{c.name}: no LIVE type for {c.data_type}")


def _q(name: str) -> str:
    return name if re.fullmatch(r"[A-Z][A-Z0-9_$#]*", name) else f'"{name}"'


def live_name(t: TableConfig) -> str:
    return f"LIVE_{t.owner}_{t.name}"


def cur_name(t: TableConfig) -> str:
    return f"CUR_{t.owner}_{t.name}"


def live_ddl(t: TableConfig, cols: list[SourceColumn]) -> str:
    """CREATE TABLE for LIVE (no source constraints: it is a log) + an index on key and version time."""
    lines = [f"  {_q(c.name):32s} {live_type(c)}" for c in cols]
    lines += [f"  {n:32s} {ty} NOT NULL" for n, ty in META_COLUMNS]
    lines.append(f"  {'EDP_RT_LOAD_TIME':32s} TIMESTAMP(6) DEFAULT SYSTIMESTAMP NOT NULL")
    names = {c.name for c in cols}
    missing = [k for k in t.key if k not in names]
    if missing:
        raise ValueError(f"{t.fqn}: key column(s) not in the source columns: {missing}")
    return (f"CREATE TABLE {SCHEMA}.{live_name(t)} (\n" + ",\n".join(lines) + "\n)")


def live_index_ddl(t: TableConfig) -> str:
    key = ", ".join(_q(k) for k in t.key)
    return f"CREATE INDEX {SCHEMA}.{live_name(t)}_KV ON {SCHEMA}.{live_name(t)} ({key}, EDP_RT_READ_TIME)"


def log_ddl() -> str:
    return (f"CREATE TABLE {SCHEMA}.{LOG_TABLE} (\n"
            "  TABLE_NAME   VARCHAR2(261) NOT NULL,\n"
            "  CYCLE_ID     VARCHAR2(16)  NOT NULL,\n"
            "  ROWS_LOADED  NUMBER        NOT NULL,\n"
            "  LOAD_TIME    TIMESTAMP(6)  DEFAULT SYSTIMESTAMP NOT NULL,\n"
            f"  CONSTRAINT {LOG_TABLE}_PK PRIMARY KEY (TABLE_NAME, CYCLE_ID)\n)")


def schema_log_ddl() -> str:
    return (f"CREATE TABLE {SCHEMA}.{SCHEMA_LOG_TABLE} (\n"
            "  TABLE_NAME        VARCHAR2(261) NOT NULL,\n"
            "  COLUMN_NAME       VARCHAR2(128) NOT NULL,\n"
            "  CYCLE_ID          VARCHAR2(16)  NOT NULL,   -- first change cycle that carried the column change\n"
            "  ACTION            VARCHAR2(20)  NOT NULL,   -- ADDED (to LIVE) | STOPPED (apply of the table stopped)\n"
            "  SOURCE_TYPE       VARCHAR2(100),\n"
            "  LIVE_TYPE_BEFORE  VARCHAR2(100),\n"
            "  LIVE_TYPE_AFTER   VARCHAR2(100),\n"
            "  DETAIL            VARCHAR2(4000),\n"
            "  LOGGED_AT         TIMESTAMP(6)  DEFAULT SYSTIMESTAMP NOT NULL,\n"
            f"  CONSTRAINT {SCHEMA_LOG_TABLE}_PK PRIMARY KEY (TABLE_NAME, COLUMN_NAME, CYCLE_ID, ACTION)\n)")


# --- source column changes -----------------------------------------------------------------------------
# Additive changes are applied to LIVE automatically: a source column LIVE does not have yet is added with the type
# rules of live_type. Everything else stops the table's apply (status SCHEMA_CHANGE) until LIVE is changed by hand:
# a value longer or with more digits than the LIVE column allows, or another type. Dropped source columns need
# nothing (LIVE keeps the column, new rows have NULL).

@dataclass(frozen=True)
class LiveColumn:
    """One row of LIVE_BASE's USER_TAB_COLUMNS."""
    data_type: str
    data_length: int
    precision: int | None
    scale: int | None

    def type_text(self) -> str:
        t = self.data_type.upper()
        if t in ("VARCHAR2", "CHAR", "RAW"):
            return f"{t}({self.data_length})"
        if t == "NUMBER" and self.precision is not None:
            return f"NUMBER({self.precision})" if not self.scale else f"NUMBER({self.precision},{self.scale})"
        if t == "NUMBER" and self.scale is not None:
            return f"NUMBER(*,{self.scale})"
        return t


def source_type_text(c: SourceColumn) -> str:
    t = c.data_type.upper()
    if t in ("VARCHAR2", "VARCHAR", "CHAR", "NVARCHAR2", "NCHAR", "RAW"):
        return f"{t}({c.data_length})"
    if t == "NUMBER":
        if c.precision is None:
            return "NUMBER" if c.scale is None else f"NUMBER(*,{c.scale})"
        return f"NUMBER({c.precision})" if not c.scale else f"NUMBER({c.precision},{c.scale})"
    return t


def _fits(live: LiveColumn, src: SourceColumn) -> str | None:
    """None if every value of the source column fits the existing LIVE column, else the reason."""
    st, lt = src.data_type.upper(), live.data_type.upper()
    want = live_type(src)                               # what a fresh LIVE would get (raises for unsupported types)
    if want.startswith("VARCHAR2"):
        need = int(want[len("VARCHAR2("):-1])
        if lt != "VARCHAR2":
            return f"source {source_type_text(src)} is text, LIVE is {live.type_text()}"
        return None if need <= live.data_length else f"needs VARCHAR2({need}), LIVE has {live.type_text()}"
    if st == "NUMBER":
        if lt != "NUMBER":
            return f"source {source_type_text(src)} is a number, LIVE is {live.type_text()}"
        if live.precision is None:                      # NUMBER or NUMBER(*,s)
            return None if live.scale is None or (src.scale or 0) <= live.scale else \
                f"source scale {src.scale} > LIVE {live.type_text()}"
        if src.precision is None:
            return f"source {source_type_text(src)} is unbounded, LIVE is {live.type_text()}"
        if src.precision - (src.scale or 0) > live.precision - (live.scale or 0) or (src.scale or 0) > (live.scale or 0):
            return f"source {source_type_text(src)} does not fit LIVE {live.type_text()}"
        return None
    if want != live.type_text():                        # DATE, TIMESTAMP(n), FLOAT, BINARY_*: same type required
        return f"source {source_type_text(src)} needs {want}, LIVE has {live.type_text()}"
    return None


@dataclass
class SchemaActions:
    adds: list[tuple[str, str, str]]                    # (column, LIVE type to add, source type)
    stops: list[tuple[str, str, str | None]]            # (column, reason, source type)


def schema_actions(file_cols: list[str], src_cols: dict[str, SourceColumn] | None,
                   live: dict[str, LiveColumn]) -> SchemaActions:
    """What a change file's columns need before they can be inserted into LIVE."""
    out = SchemaActions([], [])
    for name in file_cols:
        if name.startswith("EDP_RT_"):
            continue
        src = (src_cols or {}).get(name)
        if name not in live:
            if src is None:
                out.stops.append((name, "new column, the change file has no source type for it", None))
                continue
            try:
                out.adds.append((name, live_type(src), source_type_text(src)))
            except ValueError as e:
                out.stops.append((name, str(e), source_type_text(src)))
        elif src is not None:
            try:
                reason = _fits(live[name], src)
            except ValueError as e:
                reason = str(e)
            if reason:
                out.stops.append((name, reason, source_type_text(src)))
    return out


# --- CUR views -----------------------------------------------------------------------------------------
# Per key the newest version, from LIVE or from the nightly BASE table. Version time: LIVE EDP_RT_READ_TIME
# (source SYSDATE, local) vs BASE LOAD_DT (extract time, 'YYYY-MM-DD-HH24-MI-SS'). BASE wins a tie. Only for BASE
# tables that copy the source column by column (no joins, no renames); the view has exactly BASE's columns,
# plus EDP_RT_SOURCE ('LIVE' | 'BASE') and EDP_RT_VERSION_TIME at the end.

LOAD_DT_FORMAT = "YYYY-MM-DD-HH24-MI-SS"
# LOAD_DT is local time like EDP_RT_READ_TIME: the start of the ingestion project, e.g. DAILY_04:30
# -> ...-04-30-06, not the moment the table itself was read. BASE's version time can therefore be
# up to ~1.5 h early; a LIVE row read in that gap wins until the next cycle reads the row again.
LOAD_DT_OFFSET_HOURS = 0
REALTIME_JOB = "EDP_REALTIME"


def _base_type(c: SourceColumn) -> str:
    t = c.data_type.upper()
    if t in ("VARCHAR2", "CHAR", "RAW"):
        return f"{t}({max(c.data_length, 1)})"
    if t == "NUMBER":
        if c.precision is None:
            return "NUMBER"
        return f"NUMBER({c.precision})" if not c.scale else f"NUMBER({c.precision},{c.scale})"
    return t                                            # DATE, TIMESTAMP(n), ...


def _load_date(expr: str) -> str:
    d = f"TO_DATE({expr} DEFAULT NULL ON CONVERSION ERROR, '{LOAD_DT_FORMAT}')"
    if LOAD_DT_OFFSET_HOURS:
        d = f"({d} - {LOAD_DT_OFFSET_HOURS}/24)"
    return f"NVL({d}, DATE '1900-01-01')"


def _live_as_base(name: str, live: SourceColumn, base: SourceColumn) -> str:
    """LIVE column expression in BASE's type."""
    col, lt, bt = f"l.{_q(name)}", live.data_type.upper(), base.data_type.upper()
    if bt in ("VARCHAR2", "CHAR"):
        return f"TO_CHAR({col})" if lt in ("NUMBER", "FLOAT", "DATE") or lt.startswith("TIMESTAMP") else col
    if lt == bt.split("(")[0] or (lt.startswith("TIMESTAMP") and bt == lt):
        return col
    return f"CAST({col} AS {_base_type(base)})"


def _base_only(base: SourceColumn) -> str:
    """Value of a BASE-only (bookkeeping) column in the LIVE branch."""
    n = base.name
    if n == "LOAD_DT":
        shift = f" + {LOAD_DT_OFFSET_HOURS}/24" if LOAD_DT_OFFSET_HOURS else ""
        return f"TO_CHAR(l.EDP_RT_READ_TIME{shift}, '{LOAD_DT_FORMAT}')"
    if n == "IS_DELETED":
        return f"CAST('N' AS {_base_type(base)})"      # the row existed at the source when it was read
    if n in ("EDP_ETL_JOB_NAME", "DWH_LAST_UPDATED_BY", "INSERTED_BY"):
        return f"CAST('{REALTIME_JOB}' AS {_base_type(base)})"
    if n in ("DWH_LAST_UPDATE_DATE", "INSERT_DATE"):
        return f"CAST(l.EDP_RT_LOAD_TIME AS {_base_type(base)})"
    return f"CAST(NULL AS {_base_type(base)})"          # EDP_ROW_HASH, ORA_ROWSCN, EDP_ETL_JOB_TIME, ...


def cur_view_ddl(t: TableConfig, base_table: str, live_cols: list[SourceColumn], base_cols: list[SourceColumn]) -> str:
    live = {c.name: c for c in live_cols}
    by_base = {c.name: c for c in base_cols}
    missing_key = [k for k in t.key if k not in by_base]
    if missing_key:
        raise ValueError(f"{t.fqn}: key column(s) not in {base_table}: {missing_key}")
    if "LOAD_DT" not in by_base:
        raise ValueError(f"{t.fqn}: {base_table} has no LOAD_DT (version time)")

    def key_eq(b_alias: str, l_alias: str) -> str:
        parts = []
        for k in t.key:
            lk = _live_as_base(k, live[k], by_base[k]).replace("l.", f"{l_alias}.", 1)
            parts.append(f"{b_alias}.{_q(k)} = {lk}")
        return " AND ".join(parts)

    live_sel = [f"{_live_as_base(c.name, live[c.name], c) if c.name in live else _base_only(c)} AS {_q(c.name)}"
                for c in base_cols]
    base_sel = [f"b.{_q(c.name)}" for c in base_cols]
    key = ", ".join(_q(k) for k in t.key)
    ldt = _load_date("b.LOAD_DT")
    return (
        f"CREATE OR REPLACE VIEW {SCHEMA}.{cur_name(t)} AS\n"
        f"WITH l AS (   -- newest LIVE version per key\n"
        f"  SELECT * FROM (\n"
        f"    SELECT x.*, ROW_NUMBER() OVER (PARTITION BY {key} ORDER BY x.EDP_RT_READ_TIME DESC, x.EDP_RT_LOAD_TIME DESC) AS EDP_RT_RN\n"
        f"      FROM {SCHEMA}.{live_name(t)} x)\n"
        f"   WHERE EDP_RT_RN = 1)\n"
        f"SELECT " + ",\n       ".join(live_sel) + ",\n"
        f"       CAST('LIVE' AS VARCHAR2(4)) AS EDP_RT_SOURCE, l.EDP_RT_READ_TIME AS EDP_RT_VERSION_TIME\n"
        f"  FROM l\n"
        f" WHERE NOT EXISTS (SELECT 1 FROM {base_table} b\n"
        f"                    WHERE {key_eq('b', 'l')} AND {ldt} >= l.EDP_RT_READ_TIME)\n"
        f"UNION ALL\n"
        f"SELECT " + ",\n       ".join(base_sel) + ",\n"
        f"       CAST('BASE' AS VARCHAR2(4)), {ldt}\n"
        f"  FROM {base_table} b\n"
        f" WHERE NOT EXISTS (SELECT 1 FROM l\n"
        f"                    WHERE {key_eq('b', 'l')} AND l.EDP_RT_READ_TIME > {ldt})")


def load_cur_map(path: str) -> dict[str, str]:
    """CSV TABLE,BASE_TABLE -> {OWNER.TABLE: BASE_OWNER.BASE_TABLE}."""
    with open(path, newline="", encoding="utf-8") as f:
        return {r["TABLE"].strip().upper(): r["BASE_TABLE"].strip().upper() for r in csv.DictReader(f) if r.get("TABLE")}


# --- apply ---------------------------------------------------------------------------------------------

def committed_cycle(store: Store, t: TableConfig) -> str | None:
    """Cycle id of the table's last committed cycle (state/CURRENT.json), None before the first."""
    meta = state.load_meta(store, t)
    return None if meta is None else meta.get("cycle_id")


def change_cycles(store: Store, t: TableConfig) -> list[str]:
    """Cycle ids that wrote a changes file, oldest first."""
    ids = {m.group(1) for p in store.list(f"{state.base(t)}/changes") if (m := _CYCLE.search("/" + p))}
    return sorted(ids)


def pending(store: Store, t: TableConfig, loaded: set[str], from_cycle: str | None = None) -> list[str]:
    """Change cycles not loaded yet, up to the last committed cycle. A cycle that failed after writing its
    changes but before its commit is loaded too: its rows are real source images, and the repeated cycle's
    rows carry the same hash, so CUR shows the same row."""
    top = committed_cycle(store, t)
    if top is None:
        return []
    return [c for c in change_cycles(store, t)
            if c <= top and c not in loaded and (from_cycle is None or c >= from_cycle)]


def _py(v):
    """Parquet/pandas value -> bind value."""
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if hasattr(v, "to_pydatetime"):                    # pandas Timestamp
        return None if v != v else v.to_pydatetime()
    if hasattr(v, "item") and not isinstance(v, (str, bytes, Decimal, datetime, date)):
        return v.item()                                 # numpy scalar
    return v


def read_changes(store: Store, t: TableConfig, cycle: str
                 ) -> tuple[list[str], list[tuple], dict[str, SourceColumn] | None]:
    """(columns, rows, source column definitions or None for files written before they were stored)."""
    data = store.read(f"{state.base(t)}/changes/cycle={cycle}/part-0.parquet")
    if data is None:
        return [], [], None
    tbl = pq.read_table(io.BytesIO(data))
    cols = tbl.column_names
    rows = [tuple(_py(v) for v in r) for r in zip(*(tbl.column(c).to_pylist() for c in cols))]
    raw = (tbl.schema.metadata or {}).get(state.COLUMNS_META)
    src = None
    if raw:
        src = {d["name"]: SourceColumn(t.owner, t.name, i + 1, d["name"], d["data_type"], int(d.get("data_length") or 0),
                                       d.get("precision"), d.get("scale"))
               for i, d in enumerate(json.loads(raw))}
    return cols, rows, src


class Sink:
    """The ADW connection apply writes through (python-oracledb, thin mode)."""

    def __init__(self, conn):
        self.conn = conn

    def loaded(self, t: TableConfig) -> set[str]:
        with self.conn.cursor() as c:
            c.execute(f"SELECT cycle_id FROM {SCHEMA}.{LOG_TABLE} WHERE table_name = :t", t=t.fqn)
            return {r[0] for r in c.fetchall()}

    def live_columns(self, t: TableConfig) -> dict[str, LiveColumn]:
        with self.conn.cursor() as c:
            c.execute("SELECT column_name, data_type, data_length, data_precision, data_scale FROM user_tab_columns "
                      "WHERE table_name = :n", n=live_name(t))
            return {n: LiveColumn(d, int(l or 0), p, s) for n, d, l, p, s in c.fetchall()}

    def add_column(self, t: TableConfig, column: str, live_type_text: str) -> None:
        with self.conn.cursor() as c:                   # DDL: commits on its own
            c.execute(f"ALTER TABLE {SCHEMA}.{live_name(t)} ADD ({_q(column)} {live_type_text})")

    def log_schema(self, t: TableConfig, column: str, cycle: str, action: str, source_type: str | None,
                   before: str | None, after: str | None, detail: str | None) -> None:
        """One row per (table, column, cycle, action): a stop that repeats every run is logged once."""
        with self.conn.cursor() as c:
            c.execute(f"""MERGE INTO {SCHEMA}.{SCHEMA_LOG_TABLE} l
                          USING (SELECT :t table_name, :c column_name, :cy cycle_id, :a action FROM dual) s
                             ON (l.table_name = s.table_name AND l.column_name = s.column_name
                                 AND l.cycle_id = s.cycle_id AND l.action = s.action)
                           WHEN NOT MATCHED THEN INSERT (table_name, column_name, cycle_id, action, source_type,
                                                         live_type_before, live_type_after, detail)
                                VALUES (s.table_name, s.column_name, s.cycle_id, s.action, :st, :b, :af, :d)""",
                      t=t.fqn, c=column, cy=cycle, a=action, st=source_type, b=before, af=after,
                      d=None if detail is None else detail[:4000])
        self.conn.commit()

    def load_cycle(self, t: TableConfig, cycle: str, cols: list[str], rows: list[tuple]) -> int:
        """Rows + log row in one transaction. A second load of the same cycle fails on the log's primary key
        and is rolled back (ORA-00001), so concurrent or repeated applies never duplicate rows."""
        import oracledb
        target = f"{SCHEMA}.{live_name(t)}"
        sql = (f"INSERT INTO {target} ({', '.join(_q(c) for c in cols)}) "
               f"VALUES ({', '.join(f':{i + 1}' for i in range(len(cols)))})")
        try:
            with self.conn.cursor() as c:
                for i in range(0, len(rows), INSERT_BATCH):
                    c.executemany(sql, rows[i:i + INSERT_BATCH])
                c.execute(f"INSERT INTO {SCHEMA}.{LOG_TABLE} (table_name, cycle_id, rows_loaded) VALUES (:1, :2, :3)",
                          [t.fqn, cycle, len(rows)])
            self.conn.commit()
            return len(rows)
        except oracledb.IntegrityError:
            self.conn.rollback()
            log.warning("%s: cycle %s already loaded by another apply", t.fqn, cycle)
            return 0
        except Exception:
            self.conn.rollback()
            raise


@dataclass
class ApplyResult:
    table: str
    status: str                  # OK | SCHEMA_CHANGE | ERROR | NOT_CONFIGURED
    cycles: int = 0
    rows: int = 0
    pending_left: int = 0
    columns_added: list[str] = field(default_factory=list)
    seconds: float = 0.0
    error: str | None = None


def apply_table(t: TableConfig, store: Store, sink, *, from_cycle: str | None = None,
                max_cycles: int = 200) -> ApplyResult:
    """Load the table's pending change cycles into LIVE, oldest first. max_cycles bounds one run (a catch-up
    after a long outage continues in the next run). Before each cycle its columns are checked against LIVE:
    new source columns are added, anything else that does not fit stops the table (SCHEMA_CHANGE) at that cycle."""
    import time
    started = time.monotonic()
    res = ApplyResult(table=t.fqn, status="OK")
    try:
        todo = pending(store, t, sink.loaded(t), from_cycle)
        live = sink.live_columns(t)
        for n, cycle in enumerate(todo[:max_cycles]):
            cols, rows, src = read_changes(store, t, cycle)
            act = schema_actions(cols, src, live)
            if act.stops:
                for col, reason, st in act.stops:
                    before = live[col].type_text() if col in live else None
                    sink.log_schema(t, col, cycle, "STOPPED", st, before, None, reason)
                res.status = "SCHEMA_CHANGE"
                res.error = f"cycle {cycle}: " + "; ".join(f"{c}: {r}" for c, r, _ in act.stops)
                res.pending_left = len(todo) - n
                break
            for col, lt, st in act.adds:
                sink.add_column(t, col, lt)
                sink.log_schema(t, col, cycle, "ADDED", st, None, lt, None)
                res.columns_added.append(col)
                log.warning("%s: column %s %s added to LIVE (source %s, cycle %s)", t.fqn, col, lt, st, cycle)
            if act.adds:
                live = sink.live_columns(t)
            res.rows += sink.load_cycle(t, cycle, cols, rows)
            res.cycles += 1
        else:
            res.pending_left = max(len(todo) - max_cycles, 0)
    except Exception as e:
        log.exception("%s: apply failed", t.fqn)
        res.status, res.error = "ERROR", f"{type(e).__name__}: {e}"
    res.seconds = round(time.monotonic() - started, 2)
    return res
