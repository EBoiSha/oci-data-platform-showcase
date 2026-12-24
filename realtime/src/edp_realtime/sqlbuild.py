"""SQL for Phase A (key + row hash over the window) and Phase B (full rows of given keys), Oracle dialect.

Every column is normalised to text in one place (`norm_expr`), so the hash only changes when a value changes.
The row hash is MD5 over the normalised columns joined by CHR(31). SQL text expressions are limited to
4000 bytes, so wide tables are hashed in chunks and the chunk hashes are hashed once more.
Keys travel as normalised text; Phase B converts them back with the inverse of the normalisation.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from .config import TableConfig

CHUNK_BYTES = 3800        # below the 4000-byte limit of a SQL VARCHAR2 expression
MAX_CHUNKS = 100          # 100 x 32 hex chars stay below 4000 as well
HASH_COL = "EDP_RT_HASH"
UNSUPPORTED = ("CLOB", "NCLOB", "BLOB", "BFILE", "LONG", "LONG RAW", "XMLTYPE")


class UnsupportedColumn(ValueError):
    pass


@dataclass(frozen=True)
class Column:
    name: str
    data_type: str
    data_length: int = 0
    precision: int | None = None
    scale: int | None = None

    @property
    def base_type(self) -> str:
        t = self.data_type.upper()
        return t.split("(")[0].strip() if not t.startswith("TIMESTAMP") else t


_PLAIN = re.compile(r"^[A-Z][A-Z0-9_$#]*$")


def _q(name: str) -> str:
    return name if _PLAIN.match(name) else '"' + name.replace('"', '""') + '"'


def norm_expr(c: Column) -> tuple[str, int]:
    """(SQL expression returning text, maximum length in bytes)."""
    col, t = _q(c.name), c.base_type
    if t in ("VARCHAR2", "CHAR", "VARCHAR"):
        return col, max(c.data_length, 1)
    if t in ("NVARCHAR2", "NCHAR"):
        return f"TO_CHAR({col})", max(c.data_length, 1) * 2
    if t in ("NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "INTEGER"):
        return f"TO_CHAR({col},'TM9')", 64
    if t == "DATE":
        return f"TO_CHAR({col},'YYYYMMDDHH24MISS')", 14
    if t.startswith("TIMESTAMP") and "TIME ZONE" in t:
        return f"TO_CHAR({col},'YYYYMMDDHH24MISSFF9TZH:TZM')", 30
    if t.startswith("TIMESTAMP"):
        return f"TO_CHAR({col},'YYYYMMDDHH24MISSFF9')", 23
    if t == "RAW":
        return f"RAWTOHEX({col})", max(c.data_length, 1) * 2
    if t.startswith("INTERVAL"):
        return f"TO_CHAR({col})", 64
    if t in UNSUPPORTED or t.startswith("SYS.") or t.startswith("XMLTYPE"):
        raise UnsupportedColumn(f"{c.name}: {c.data_type} cannot be hashed in SQL")
    raise UnsupportedColumn(f"{c.name}: unknown data type {c.data_type}")


def key_from_text(c: Column, bind: str) -> str:
    """Inverse of norm_expr for key columns: turns a text bind back into the column's type."""
    t = c.base_type
    if t in ("NUMBER", "FLOAT", "INTEGER", "BINARY_FLOAT", "BINARY_DOUBLE"):
        return f"TO_NUMBER({bind})"
    if t == "DATE":
        return f"TO_DATE({bind},'YYYYMMDDHH24MISS')"
    if t.startswith("TIMESTAMP") and "TIME ZONE" not in t:
        return f"TO_TIMESTAMP({bind},'YYYYMMDDHH24MISSFF9')"
    if t in ("VARCHAR2", "CHAR", "VARCHAR"):
        return bind
    raise UnsupportedColumn(f"{c.name}: {c.data_type} not supported as a key column")


def _chunks(cols: list[Column]) -> list[str]:
    chunks, cur, size = [], [], 0
    for c in cols:
        expr, n = norm_expr(c)
        if cur and size + n + 1 > CHUNK_BYTES:
            chunks.append(cur)
            cur, size = [], 0
        cur.append(expr)
        size += n + 1
    if cur:
        chunks.append(cur)
    out = []
    for items in chunks:
        # a single wide column has no room for a delimiter; NVL keeps a NULL distinguishable from no chunk
        out.append(f"NVL({items[0]},CHR(30))" if len(items) == 1 else "||CHR(31)||".join(items))
    return out


def hash_expr(cols: list[Column]) -> str:
    chunks = _chunks(cols)
    if len(chunks) > MAX_CHUNKS:
        raise UnsupportedColumn(f"table too wide to hash: {len(chunks)} chunks")
    if len(chunks) == 1:
        return f"RAWTOHEX(STANDARD_HASH({chunks[0]},'MD5'))"
    inner = "||".join(f"RAWTOHEX(STANDARD_HASH({c},'MD5'))" for c in chunks)
    return f"RAWTOHEX(STANDARD_HASH({inner},'MD5'))"


def _key_cols(t: TableConfig, cols: list[Column]) -> list[Column]:
    by = {c.name: c for c in cols}
    missing = [k for k in t.key if k not in by]
    if missing:
        raise ValueError(f"{t.fqn}: key column(s) not in the table: {missing}")
    return [by[k] for k in t.key]


def _key_select(t: TableConfig, cols: list[Column]) -> str:
    return ", ".join(f"{norm_expr(c)[0]} AS EDP_RT_K{i}" for i, c in enumerate(_key_cols(t, cols)))


def window_predicate(t: TableConfig, has_lo: bool) -> str:
    """WHERE clause of Phase A, one indexed column, no OR. has_lo False = whole table."""
    w = t.window
    if not has_lo or w.kind == "full":
        return ""
    op = ">" if w.kind == "key_range" else ">="
    return f" WHERE {_q(w.column)} {op} :lo"


def phase_a_sql(t: TableConfig, cols: list[Column], has_lo: bool) -> str:
    return (f"SELECT {_key_select(t, cols)}, {hash_expr(cols)} AS {HASH_COL} "
            f"FROM {t.owner}.{t.name}{window_predicate(t, has_lo)}")


def phase_b_sql(t: TableConfig, cols: list[Column], n_keys: int) -> str:
    """Full rows + hash for n_keys keys; binds :k<i>_<j> (key i, column j)."""
    keys = _key_cols(t, cols)
    if len(keys) == 1:
        lst = ", ".join(key_from_text(keys[0], f":k{i}_0") for i in range(n_keys))
        where = f"{_q(keys[0].name)} IN ({lst})"
    else:
        tup = ", ".join("(" + ", ".join(key_from_text(c, f":k{i}_{j}") for j, c in enumerate(keys)) + ")"
                        for i in range(n_keys))
        where = f"({', '.join(_q(c.name) for c in keys)}) IN ({tup})"
    sel = ", ".join(_q(c.name) for c in cols)
    return (f"SELECT {sel}, {_key_select(t, cols)}, {hash_expr(cols)} AS {HASH_COL} "
            f"FROM {t.owner}.{t.name} WHERE {where}")


def max_key_sql(t: TableConfig) -> str:
    return f"SELECT MAX({_q(t.window.column)}) FROM {t.owner}.{t.name}"


COLUMNS_SQL = ("SELECT column_name, data_type, data_length, data_precision, data_scale FROM all_tab_columns "
               "WHERE owner = :owner AND table_name = :name ORDER BY column_id")
