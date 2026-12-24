#!/usr/bin/env python3
"""edp_raw_query.core: query the EDP RAW layer's parquet files in OCI Object Storage with Python (pyarrow), read-only.

No SQL against the ADW external tables: the part files are read directly, only the slices, row groups and columns a
query needs. Where a table's folder comes from (first that applies): --bucket/--folder, a catalog file (--catalog,
made once with --export-catalog by someone with ADW access), the local cache, or one read-only EDP_JOB_REGISTRY
query on the ADW (optional, needs python-oracledb and an ADW login config).

Filters are pyarrow expressions: f('COL') == v, !=, <, <=, >, >=, & (and), | (or), ~ (not), f('COL').isin([...]),
f('COL').is_null(). Column names as stored (upper case). Values: 'text', 123, D('1.5') for decimal columns,
datetime(2026, 11, 1) for timestamps (INT96 read as timestamp[us], wall time as stored). LOAD_DT is the slice name
(string 'YYYY-MM-DD-HH-MM-SS'); select slices with slice_from/slice_to/last instead of filtering on it.

Every result row carries LOAD_DT (its slice), EDP_ROW_HASH as lowercase hex and EDP_HASH_FMT: '1.0.0' (16 binary
bytes in the file, Oracle STANDARD_HASH) or '2.x' (hex string in the file, Spark md5(concat(coalesce(...)))); a hash
lookup finds a value in both kinds. The two algorithms differ, so one source row has different hashes in 1.0.0 and
2.x slices. Schemas differ between slices: missing columns are NULL, differing types are widened where pyarrow can,
otherwise the column becomes a string. A slice that lacks a filter column is skipped (skipped_files); a filter that
does not fit a slice's types is reported per slice in errors. Dates before 1582-10-15 in slices written with Spark's
LEGACY rebase (footer keys org.apache.spark.legacyINT96 / legacyDateTime) are read back as Spark reads them.
"""
from __future__ import annotations

import argparse
import ast
import io
import json
import os
import sys
import threading
import time
import _thread
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from .store import SMALL_FILE, RangeFile, make_store

HASH, FMT, LDT = "EDP_ROW_HASH", "EDP_HASH_FMT", "LOAD_DT"
LEGACY_INT96, LEGACY_DT = b"org.apache.spark.legacyINT96", b"org.apache.spark.legacyDateTime"
CUT_DAYS = -141427                    # 1582-10-15, days since 1970-01-01
DAY_US = 86_400_000_000
UNIX_JDN = 2440588
FORMAT = ds.ParquetFileFormat(read_options=ds.ParquetReadOptions(coerce_int96_timestamp_unit="us"))
CTX_COLS = "TABLE_ID, PROJECT_ID, SCHEMA_NAME, TABLE_NAME, TABLE_TYPE, HOST, LOCATION, IS_ACTIVE"
CTX_SQL = f"SELECT {CTX_COLS} FROM {{o}}.EDP_JOB_REGISTRY WHERE TABLE_NAME = :t AND IS_ACTIVE = 'Y'"
ALL_SQL = (f"SELECT {CTX_COLS} FROM {{o}}.EDP_JOB_REGISTRY WHERE IS_ACTIVE = 'Y' AND UPPER(TABLE_TYPE) = 'INGESTION' "
           "AND LTRIM(LOCATION, '/') LIKE 'raw/%'")
CACHE_DIR = os.path.expanduser(os.environ.get("RAWQ_CACHE_DIR", "~/.cache/edp_raw_query"))


class QueryError(Exception):
    pass


def f(name: str) -> ds.Expression:
    return ds.field(name)


# ---------------------------------------------------------------------------------------------------- where is it
def pick_context(rows, name: str, delta: bool = False) -> dict:
    """rows: active EDP_JOB_REGISTRY rows for the table name (or name_DELTA). name: TABLE, SCHEMA.TABLE or
    PROJECT.SCHEMA.TABLE. Returns {bucket, folder, tables}; refuses when the name points to more than one folder."""
    parts = name.upper().split(".")
    table = parts[-1] + ("_DELTA" if delta else "")
    schema = parts[-2] if len(parts) > 1 else None
    project = parts[-3] if len(parts) > 2 else None
    cands = [r for r in rows if (r["TABLE_NAME"] or "").upper() == table
             and (r["TABLE_TYPE"] or "").upper() == "INGESTION"
             and str(r["LOCATION"] or "").lstrip("/").startswith("raw/")
             and str(r["HOST"] or "").startswith("oci://") and "@" in str(r["HOST"])
             and (not schema or (r["SCHEMA_NAME"] or "").upper() == schema)
             and (not project or (r["PROJECT_ID"] or "").upper() == project)]
    where = {}
    for r in cands:
        key = (str(r["HOST"])[6:].split("@")[0], str(r["LOCATION"]).lstrip("/").rstrip("/") + "/")
        where.setdefault(key, []).append(f"{r['PROJECT_ID']}.{r['SCHEMA_NAME']}.{r['TABLE_NAME']} ({r['TABLE_ID']})")
    if len(where) != 1:
        raise QueryError(f"{name}: {len(where)} RAW folders {sorted(where.items())}; name it as PROJECT.SCHEMA.TABLE "
                         "or pass --bucket/--folder")
    (bucket, folder), tables = next(iter(where.items()))
    return {"bucket": bucket, "folder": folder, "tables": tables}


def _read_json(path):
    try:
        return json.load(open(path))
    except (OSError, ValueError):
        return {}


def resolve(name: str, delta=False, catalog=None, adw_config=None, cache_dir=None, refresh=False, db=None) -> dict:
    """{bucket, folder, tables} of a RAW (or _DELTA) table: catalog file, then cache, then the ADW (cached)."""
    key = name.upper() + ("#DELTA" if delta else "")
    if catalog:
        cat = _read_json(catalog)
        hit = cat.get(key) or catalog_lookup(cat, name, delta)
        if hit:
            return hit
    cache_dir = cache_dir or CACHE_DIR
    cache = os.path.join(cache_dir, "ctx.json")
    cached = _read_json(cache)
    if key in cached and not refresh:
        return cached[key]
    rows = adw_rows(CTX_SQL, t=name.upper().split(".")[-1] + ("_DELTA" if delta else ""), adw_config=adw_config, db=db)
    out = pick_context(rows, name, delta)
    cached[key] = out
    os.makedirs(cache_dir, exist_ok=True)
    tmp = cache + f".{os.getpid()}"
    with open(tmp, "w") as fh:
        json.dump(cached, fh, indent=1, sort_keys=True)
    os.replace(tmp, cache)
    return out


def catalog_lookup(cat: dict, name: str, delta=False):
    """Catalog entries are keyed PROJECT.SCHEMA.TABLE (or with #DELTA); a shorter name must match one folder."""
    parts = name.upper().split(".")
    want = parts[-1] + ("_DELTA" if delta else "")
    hits = {}
    for k, v in cat.items():
        if k.startswith("_"):
            continue
        p, sch, t = k.split("#")[0].split(".")
        if t == want and (len(parts) < 2 or sch == parts[-2]) and (len(parts) < 3 or p == parts[-3]):
            hits[(v["bucket"], v["folder"])] = v
    if len(hits) > 1:
        raise QueryError(f"{name}: {len(hits)} folders in the catalog {sorted(hits)}; name it as PROJECT.SCHEMA.TABLE")
    return next(iter(hits.values()), None)


def export_catalog(path, adw_config=None, db=None) -> int:
    """All active RAW/_DELTA folders from EDP_JOB_REGISTRY into a JSON catalog (no secrets, folder names only)."""
    rows = adw_rows(ALL_SQL, adw_config=adw_config, db=db)
    cat = {"_comment": f"EDP_JOB_REGISTRY active INGESTION raw/ rows, exported {datetime.now():%Y-%m-%d %H:%M}"}
    for r in rows:
        if not (str(r["HOST"] or "").startswith("oci://") and "@" in str(r["HOST"])):
            continue
        cat[f"{r['PROJECT_ID']}.{r['SCHEMA_NAME']}.{r['TABLE_NAME']}".upper()] = {
            "bucket": str(r["HOST"])[6:].split("@")[0], "folder": str(r["LOCATION"]).lstrip("/").rstrip("/") + "/",
            "tables": [f"{r['PROJECT_ID']}.{r['SCHEMA_NAME']}.{r['TABLE_NAME']} ({r['TABLE_ID']})"]}
    with open(path, "w") as fh:
        json.dump(cat, fh, indent=1, sort_keys=True)
    return len(cat) - 1


def adw_rows(sql, adw_config=None, db=None, **binds):
    close = db is None
    if db is None:
        db = adw_connect(adw_config)
    try:
        owner = getattr(db, "owner", "ETLUSER")
        with db.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute(sql.format(o=owner), **binds)
            cols = [x[0] for x in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
    finally:
        if close:
            db.close()


def _secret(a, key):
    if a.get(key + "_file"):
        return open(os.path.expanduser(a[key + "_file"])).read().strip()
    if a.get(key + "_env"):
        return os.environ[a[key + "_env"]]
    return None


def adw_connect(config_path=None):
    """ADW login from a JSON file (default $RAWQ_ADW_CONFIG or ~/.config/edp_raw_query/adw.json); an "adw" section
    is used if present (so a vm_backfill vmbf_config.json works as is). Keys: dsn, user, password_file or
    password_env, config_dir (wallet), wallet_password_file or wallet_password_env, owner (default ETLUSER),
    ident (session label: CLIENT_IDENTIFIER/MODULE, and PROGRAM/OSUSER in thin mode; default: not set)."""
    import oracledb
    path = os.path.expanduser(config_path or os.environ.get("RAWQ_ADW_CONFIG", "~/.config/edp_raw_query/adw.json"))
    if not os.path.exists(path):
        raise QueryError(f"no ADW config {path}: pass --bucket/--folder or --catalog, or create the config (README)")
    cfg = json.load(open(path))
    a = cfg.get("adw", cfg)
    kw = {"user": a["user"], "password": _secret(a, "password"),
          "dsn": os.environ.get("RAWQ_ADW_DSN") or a["dsn"]}
    if a.get("config_dir"):
        kw.update(config_dir=a["config_dir"], wallet_location=a.get("wallet_location", a["config_dir"]))
    wp = _secret(a, "wallet_password")
    if wp:
        kw["wallet_password"] = wp
    ident = os.environ.get("RAWQ_DB_IDENT") or a.get("ident") or cfg.get("ident")
    if ident and oracledb.is_thin_mode():
        kw.update(program=ident, osuser=ident, driver_name=ident)
    c = oracledb.connect(**kw)
    c.module = ident or "edp_raw_query"
    c.action = "raw_query"
    if ident:
        c.client_identifier = ident
    c.owner = a.get("owner") or cfg.get("audit_owner", "ETLUSER")
    return c


# ---------------------------------------------------------------------------------------------------- listing
def slice_of(folder: str, name: str):
    head = name[len(folder):].split("/", 1)[0]
    return head[len("load_dt="):] if head.startswith("load_dt=") else None


def is_part(folder: str, name: str) -> bool:
    rest = name[len(folder):]
    return name.endswith(".parquet") and not any(seg.startswith(("_", ".")) for seg in rest.split("/"))


def list_files(store, bucket, folder, slice_from=None, slice_to=None, last=None, only=None):
    """Part files of the selected slices, newest slice first: [(slice, name, size)], plus per-slice info.
    slice_from / slice_to compare as strings, so '2026-11' or '2026-11-01' work as prefixes (slice_to includes the prefix)."""
    objs = store.list(bucket, f"{folder}load_dt=")
    info = {}
    files = []
    for n, s in objs:
        sl = slice_of(folder, n)
        if sl is None:
            continue
        i = info.setdefault(sl, {"files": 0, "bytes": 0, "success": False, "temporary": False})
        if n.endswith("/_SUCCESS"):
            i["success"] = True
        if "_temporary" in n:
            i["temporary"] = True
        if is_part(folder, n):
            i["files"] += 1
            i["bytes"] += s
            files.append((sl, n, s))
    sel = sorted(s for s in info if (not slice_from or s >= slice_from) and (not slice_to or s[:len(slice_to)] <= slice_to)
                 and (not only or s in only))
    if last:
        sel = sel[-last:]
    keep = set(sel)
    files = sorted((x for x in files if x[0] in keep), key=lambda x: (x[0], x[1]), reverse=True)
    return files, {s: info[s] for s in sorted(keep, reverse=True)}


def open_fragment(store, bucket, name, size):
    if size <= SMALL_FILE:
        src = pa.BufferReader(store.get(bucket, name))
    else:
        src = io.BufferedReader(RangeFile(store, bucket, name, size), buffer_size=8 << 20)
    frag = FORMAT.make_fragment(src)
    frag.ensure_complete_metadata()
    return frag


# ---------------------------------------------------------------------------------------------------- hash + dates
def hash_hex(arr) -> pa.Array:
    """16-byte binary hashes -> lowercase hex strings (NULL stays NULL)."""
    arr = arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr
    if pa.types.is_string(arr.type):
        return arr
    if pa.types.is_large_string(arr.type):
        return arr.cast(pa.string())
    return pa.array([None if v is None else v.hex() for v in arr.to_pylist()], pa.string())


def hash_expr(hash_type, value: str):
    """Filter on EDP_ROW_HASH for a hex value, in the slice's own storage type (binary 1.0.0 / string 2.x)."""
    v = value.strip().lower()
    if pa.types.is_binary(hash_type) or pa.types.is_large_binary(hash_type) or pa.types.is_fixed_size_binary(hash_type):
        return ds.field(HASH) == pa.scalar(bytes.fromhex(v), hash_type)
    return ds.field(HASH) == v


def julian_to_gregorian_days(days: np.ndarray) -> np.ndarray:
    """Spark's rebaseJulianToGregorianDays (UTC) for days before 1582-10-15: read the day number as a Julian calendar
    date, keep year/month/day, re-read them in the proleptic Gregorian calendar. Inverse of the LEGACY write rebase."""
    days = days.astype(np.int64)
    out = days.copy()
    m = days < CUT_DAYS
    if m.any():
        c = days[m] + UNIX_JDN + 32082                              # Julian Day Number -> Julian calendar date
        d = (4 * c + 3) // 1461
        e = c - (1461 * d) // 4
        mm = (5 * e + 2) // 153
        day = e - (153 * mm + 2) // 5 + 1
        month = mm + 3 - 12 * (mm // 10)
        year = d - 4800 + mm // 10
        a = (14 - month) // 12                                      # Gregorian calendar date -> JDN
        yy = year + 4800 - a
        m2 = month + 12 * a - 3
        jdn = day + (153 * m2 + 2) // 5 + 365 * yy + yy // 4 - yy // 100 + yy // 400 - 32045
        out[m] = jdn - UNIX_JDN
    return out


def _unrebase(arr):
    arr = arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr
    is_date = pa.types.is_date32(arr.type)
    ints = arr.cast(pa.int32() if is_date else pa.int64())
    valid = ~np.asarray(ints.is_null().to_numpy(zero_copy_only=False))
    vals = np.asarray(ints.fill_null(0).to_numpy(zero_copy_only=False)).astype(np.int64)
    if is_date:
        new = julian_to_gregorian_days(vals)
    else:
        unit = {"s": 1_000_000, "ms": 1000, "us": 1, "ns": 0}[arr.type.unit]
        if not unit:
            return arr
        us = vals * unit
        dd = np.floor_divide(us, DAY_US)
        new = (julian_to_gregorian_days(dd) * DAY_US + (us - dd * DAY_US)) // unit
    return pa.array(new.astype(np.int32 if is_date else np.int64), mask=~valid).cast(arr.type)


def legacy_columns(frag) -> set:
    """Columns stored Julian-rebased: INT96 columns if legacyINT96 is in the footer, other dates/timestamps if
    legacyDateTime is."""
    kv = frag.metadata.metadata or {}
    i96, dt = LEGACY_INT96 in kv, LEGACY_DT in kv
    if not (i96 or dt):
        return set()
    ps, out = frag.metadata.schema, set()
    phys = {ps.column(i).path.split(".")[0]: ps.column(i).physical_type for i in range(len(ps))}
    for fld in frag.physical_schema:
        if not (pa.types.is_timestamp(fld.type) or pa.types.is_date32(fld.type)):
            continue
        if (phys.get(fld.name) == "INT96" and i96) or (phys.get(fld.name) != "INT96" and dt):
            out.add(fld.name)
    return out


# ---------------------------------------------------------------------------------------------------- filter fields
_FIELDS_CACHE: dict = {}


def filter_fields(expr, schema: pa.Schema):
    """Columns of `schema` the expression uses, or raises QueryError when it does not fit the schema (missing column,
    type mismatch). Found by binding the expression against empty tables (no data involved)."""
    key = (str(expr), schema.to_string(show_schema_metadata=False))
    if key in _FIELDS_CACHE:
        r = _FIELDS_CACHE[key]
        if isinstance(r, Exception):
            raise r
        return r
    empty = schema.empty_table()
    try:
        empty.filter(expr)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError) as e:
        err = QueryError(("missing column: " if "No match for FieldRef" in str(e) else "") + str(e).splitlines()[0])
        _FIELDS_CACHE[key] = err
        raise err
    used = set()
    for name in schema.names:
        try:
            empty.drop_columns([name]).filter(expr)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
            used.add(name)
    _FIELDS_CACHE[key] = used
    return used


# ---------------------------------------------------------------------------------------------------- reading
def read_file(store, bucket, sl, name, size, columns=None, filter=None, hash_value=None, rebase=True, count_only=False):
    """One part file -> (table or row count, stats). Table columns: requested ones present in the file, LOAD_DT,
    EDP_ROW_HASH as hex + EDP_HASH_FMT (when the hash is selected)."""
    frag = open_fragment(store, bucket, name, size)
    schema = frag.physical_schema
    upper = {n.upper(): n for n in schema.names}
    st = {"file": name, "slice": sl, "rows_in_file": frag.metadata.num_rows}
    expr = filter
    if hash_value is not None:
        if HASH not in upper:
            return None, {**st, "skipped": "no EDP_ROW_HASH"}
        he = hash_expr(schema.field(upper[HASH]).type, hash_value)
        expr = he if expr is None else (expr & he)
    if expr is None and count_only:
        return frag.metadata.num_rows, st
    try:
        used = filter_fields(expr, schema) if expr is not None else set()
    except QueryError as e:
        if str(e).startswith("missing column"):
            return None, {**st, "skipped": str(e)[:200]}
        raise
    want = [upper[c.upper()] for c in columns if c.upper() in upper] if columns else list(schema.names)
    legacy = legacy_columns(frag) if rebase else set()
    if count_only:
        want = []
    if legacy & used:          # the filter needs Gregorian values: read, un-rebase, then filter in memory
        t = frag.to_table(columns=sorted(set(want) | used))
        for c in legacy & set(t.schema.names):
            t = t.set_column(t.schema.get_field_index(c), t.schema.field(c), _unrebase(t[c]))
        t = t.filter(expr).select(want)
    else:                      # pushdown: row-group statistics, only the needed column chunks
        t = frag.to_table(columns=want, filter=expr)
        for c in legacy & set(want):
            t = t.set_column(t.schema.get_field_index(c), t.schema.field(c), _unrebase(t[c]))
    st["rows"] = t.num_rows
    if count_only:
        return t.num_rows, st
    if HASH in t.schema.names:
        is_bin = not (pa.types.is_string(t.schema.field(HASH).type) or pa.types.is_large_string(t.schema.field(HASH).type))
        t = t.set_column(t.schema.get_field_index(HASH), pa.field(HASH, pa.string()), hash_hex(t[HASH]))
        t = t.append_column(FMT, pa.array(["1.0.0" if is_bin else "2.x"] * t.num_rows, pa.string()))
    t = t.append_column(LDT, pa.array([sl] * t.num_rows, pa.string()))
    return t, st


def unify(tables):
    """Concatenate tables whose schemas differ: missing columns NULL, types widened permissively, else string."""
    tables = [t for t in tables if t is not None]
    if not tables:
        return pa.table({})
    try:
        return pa.concat_tables(tables, promote_options="permissive")
    except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError):
        pass
    types = {}
    for t in tables:
        for fl in t.schema:
            types.setdefault(fl.name, set()).add(fl.type)
    clash = {n for n, ts in types.items() if len(ts) > 1}
    fixed = []
    for t in tables:
        for n in clash & set(t.schema.names):
            i = t.schema.get_field_index(n)
            col = t[n]
            if pa.types.is_binary(col.type) or pa.types.is_large_binary(col.type):
                col = pa.chunked_array([hash_hex(col)])
            t = t.set_column(i, pa.field(n, pa.string()), pc.cast(col, pa.string()))
        fixed.append(t)
    return pa.concat_tables(fixed, promote_options="permissive")


def latest_by(t: pa.Table, keys) -> pa.Table:
    """Per key, the row from the newest slice (the current state of the key in the selected slices)."""
    if not t.num_rows:
        return t
    keys = [k.upper() if k.upper() in t.schema.names else k for k in keys]
    order = pc.sort_indices(t, sort_keys=[(LDT, "descending")])
    s = t.take(order).append_column("__i", pa.array(np.arange(t.num_rows, dtype=np.int64)))
    first = s.group_by(keys, use_threads=False).aggregate([("__i", "min")])["__i_min"]
    return s.take(first.combine_chunks()).drop_columns(["__i"])


def run_query(store, bucket, folder, columns=None, filter=None, hash_value=None, slice_from=None, slice_to=None,
              last=None, only=None, rebase=True, count_only=False, count_by=None, limit=None, threads=8,
              max_rows=5_000_000, latest=None):
    """The engine behind query() and the CLI. Returns (table or count, stats)."""
    files, info = list_files(store, bucket, folder, slice_from, slice_to, last, only)
    res = {"slices": 0, "files": 0, "bytes_listed": 0, "rows_in_files": 0, "rows": 0, "skipped_files": 0, "errors": []}
    res.update(slices=len(info), files=len(files), bytes_listed=sum(s for _, _, s in files))
    cols = None
    if count_by and not columns:
        columns = [k for k in count_by if k.upper() != LDT] or ["__none__"]
    if columns:
        cols = list(dict.fromkeys([c.upper() for c in columns] + [k.upper() for k in (count_by or []) + (latest or [])
                                                                    if k.upper() != LDT]))
    counting = count_only and not count_by
    tables, total, lock, stop = [], 0, threading.Lock(), threading.Event()

    def one(x):
        if stop.is_set():
            return None, None
        sl, n, s = x
        return read_file(store, bucket, sl, n, s, cols, filter, hash_value, rebase, counting)

    with ThreadPoolExecutor(max(1, threads)) as ex:
        futs = {ex.submit(one, x): x for x in files}
        for fut in as_completed(futs):
            sl = futs[fut][0]
            try:
                out, st = fut.result()
            except QueryError as e:
                res["errors"].append({"slice": sl, "error": str(e)[:200]})
                continue
            if st is None:
                continue
            res["rows_in_files"] += st.get("rows_in_file", 0)
            if st.get("skipped"):
                res["skipped_files"] += 1
                continue
            if counting:
                total += out
                continue
            if count_by:
                keys = [k.upper() if k.upper() in out.schema.names else k for k in count_by]
                missing = [k for k in keys if k not in out.schema.names]
                for k in missing:
                    out = out.append_column(k, pa.nulls(out.num_rows, pa.string()))
                out = out.group_by(keys).aggregate([([], "count_all")])
            with lock:
                tables.append(out)
                total += out.num_rows if not count_by else 0
                if not count_by and total > max_rows:
                    stop.set()
                    raise QueryError(f"more than {max_rows:,} matching rows: narrow the filter/slices, use --count or "
                                     "--count-by, or raise --max-rows")
                if limit and not latest and total >= limit:
                    stop.set()
    if counting:
        res["rows"] = total
        res["errors"] = res["errors"][:20]
        return total, res
    t = unify(tables)
    if count_by:
        keys = [k.upper() if k.upper() in t.schema.names else k for k in count_by]
        t = t.group_by(keys).aggregate([("count_all", "sum")]).rename_columns(keys + ["ROWS"]) if t.num_rows \
            else pa.table({**{k: pa.array([], pa.string()) for k in keys}, "ROWS": pa.array([], pa.int64())})
        t = t.sort_by([(k, "ascending") for k in keys])
    else:
        if latest:
            t = latest_by(t, latest)
        if t.num_rows:
            t = t.sort_by([(LDT, "descending")])
        if limit:
            t = t.slice(0, limit)
        if cols is None and t.num_rows:      # stable column order: the file's own order, then the added columns
            front = [c for c in t.schema.names if c not in (FMT, LDT)]
            t = t.select(front + [c for c in (FMT, LDT) if c in t.schema.names])
    res["rows"] = t.num_rows
    res["errors"] = res["errors"][:20]
    return t, res


def query(name=None, filter=None, columns=None, slice_from=None, slice_to=None, last=None, slices=None, hash=None,
          latest_by=None, limit=None, delta=False, bucket=None, folder=None, catalog=None, store="auto", rebase=True,
          threads=8, max_rows=5_000_000, adw_config=None, **store_kw):
    """Rows of a RAW (or _DELTA) table as a pyarrow.Table (see the module doc). store: 'auto' (OCI config file, else
    instance principal), 'api_key', 'instance_principal', 'local:<folder>' or a store object; store_kw: config_file,
    profile, region, namespace."""
    if not (bucket and folder):
        loc = resolve(name, delta=delta, catalog=catalog, adw_config=adw_config)
        bucket, folder = loc["bucket"], loc["folder"]
    t, _ = run_query(make_store(store, **store_kw), bucket, folder.lstrip("/").rstrip("/") + "/", columns=columns,
                     filter=filter, hash_value=hash, slice_from=slice_from, slice_to=slice_to, last=last, only=slices,
                     rebase=rebase, limit=limit, threads=threads, max_rows=max_rows, latest=latest_by)
    return t


# ---------------------------------------------------------------------------------------------------- schema view
def schema_view(store, bucket, folder, files, threads=8):
    """Distinct column sets/types over the selected slices: [{from, to, slices, columns or changes}]."""
    first = {}
    for sl, n, s in files:                      # one file per slice is enough (Spark writes one schema per slice)
        first.setdefault(sl, (n, s))

    def one(item):
        sl, (n, s) = item
        frag = open_fragment(store, bucket, n, s)
        ps = frag.metadata.schema
        phys = {ps.column(i).path.split(".")[0]: ps.column(i).physical_type for i in range(len(ps))}
        legacy = sorted(k.decode().rsplit(".", 1)[-1] for k in (frag.metadata.metadata or {})
                        if k in (LEGACY_INT96, LEGACY_DT))
        return sl, [(fl.name, str(fl.type) + (" (INT96)" if phys.get(fl.name) == "INT96" else ""))
                    for fl in frag.physical_schema], legacy

    with ThreadPoolExecutor(max(1, threads)) as ex:
        got = sorted(ex.map(one, first.items()))
    groups, prev = [], None
    for sl, cols, legacy in got:
        sig = (tuple(cols), tuple(legacy))
        if prev and prev["sig"] == sig:
            prev["to"], prev["slices"] = sl, prev["slices"] + 1
            continue
        g = {"from": sl, "to": sl, "slices": 1, "sig": sig, "legacy": legacy}
        if prev is None:
            g["columns"] = [f"{n} {t}" for n, t in cols]
        else:
            old, new = dict(prev["sig"][0]), dict(cols)
            g["added"] = [f"{n} {t}" for n, t in cols if n not in old]
            g["dropped"] = [n for n in old if n not in new]
            g["changed"] = [f"{n} {old[n]} -> {t}" for n, t in cols if n in old and old[n] != t]
        groups.append(g)
        prev = g
    for g in groups:
        g.pop("sig")
    return groups


# ---------------------------------------------------------------------------------------------------- CLI
_FILTER_NAMES = {"f": f, "field": f, "datetime": datetime, "date": date, "D": Decimal, "Decimal": Decimal}
_FILTER_NODES = (ast.Expression, ast.Call, ast.Attribute, ast.Name, ast.Load, ast.Constant, ast.List, ast.Tuple,
                 ast.Compare, ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.BinOp, ast.BitAnd, ast.BitOr,
                 ast.UnaryOp, ast.Invert, ast.USub, ast.keyword)


def parse_filter(text):
    """--filter text -> pyarrow expression. Only the names above, literals, comparisons, & | ~ and public methods
    (no builtins, no dunder attributes); checked on the syntax tree before it is evaluated."""
    if not text:
        return None
    try:
        tree = ast.parse(text.strip(), mode="eval")
    except SyntaxError as x:
        raise QueryError(f"--filter: {x.msg}")
    for node in ast.walk(tree):
        if isinstance(node, ast.BoolOp):
            raise QueryError("--filter: use & | ~ with brackets, not and/or/not")
        if not isinstance(node, _FILTER_NODES):
            raise QueryError(f"--filter: {type(node).__name__} not allowed")
        if isinstance(node, ast.Name) and node.id not in _FILTER_NAMES:
            raise QueryError(f"--filter: unknown name {node.id} (allowed: {', '.join(_FILTER_NAMES)})")
        if isinstance(node, ast.Attribute) and node.attr.startswith("_"):
            raise QueryError(f"--filter: attribute {node.attr} not allowed")
    try:
        e = eval(compile(tree, "<filter>", "eval"), {"__builtins__": __builtins__}, dict(_FILTER_NAMES))  # noqa: S307
    except Exception as x:
        raise QueryError(f"--filter: {type(x).__name__}: {x}")
    if not isinstance(e, ds.Expression):
        raise QueryError("--filter must be a pyarrow expression, e.g. f('CONTRACT_NO') == 'P1'")
    return e


def parse(argv):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", nargs="?", help="RAW table: TABLE, SCHEMA.TABLE or PROJECT.SCHEMA.TABLE")
    ap.add_argument("--delta", action="store_true", help="the table's _DELTA folder instead of RAW")
    ap.add_argument("--bucket", help="with --folder: read this folder, no ADW lookup")
    ap.add_argument("--folder", help="e.g. raw/app/core/amnd/")
    ap.add_argument("--filter", help="pyarrow expression, e.g. \"f('CONTRACT_NO') == 'P1'\"")
    ap.add_argument("--hash", help="EDP_ROW_HASH value as hex (found in binary and string slices)")
    ap.add_argument("--columns", help="comma-separated; default all")
    ap.add_argument("--slice-from", help="first slice (string prefix compare, e.g. 2026-11-01)")
    ap.add_argument("--slice-to", help="last slice (prefix included, e.g. 2026-11 = all of November)")
    ap.add_argument("--last", type=int, help="only the newest N slices (after --slice-from/--slice-to)")
    ap.add_argument("--slice", action="append", dest="only", help="exactly this slice (repeatable)")
    ap.add_argument("--slices", action="store_true", help="list slices (files, bytes, _SUCCESS) and stop")
    ap.add_argument("--schema", action="store_true", help="column sets/types over the selected slices and stop")
    ap.add_argument("--count", action="store_true", help="only the number of matching rows")
    ap.add_argument("--count-by", help="comma-separated columns (LOAD_DT allowed): row counts per group")
    ap.add_argument("--latest-by", help="key columns: keep each key's row from the newest slice")
    ap.add_argument("--limit", type=int, help="at most N rows (newest slices first)")
    ap.add_argument("--show", type=int, default=None, help="print N rows (default 10 without --out, 0 with --out)")
    ap.add_argument("--out", help="write the result to a local .parquet or .csv file")
    ap.add_argument("--no-rebase", action="store_true", help="show pre-1582 dates of LEGACY slices as stored")
    ap.add_argument("--auth", default="auto", help="auto (OCI config file if present, else instance principal), "
                    "api_key, instance_principal, or local:<folder>")
    ap.add_argument("--oci-config", help="OCI config file (default ~/.oci/config or $OCI_CONFIG_FILE)")
    ap.add_argument("--profile", help="profile in the OCI config file (default DEFAULT or $OCI_CLI_PROFILE)")
    ap.add_argument("--region", help="default: from the config file; instance principal: eu-frankfurt-1")
    ap.add_argument("--namespace", help="Object Storage namespace (default examplens or $RAWQ_NAMESPACE)")
    ap.add_argument("--catalog", default=os.environ.get("RAWQ_CATALOG"),
                    help="JSON table -> folder map (from --export-catalog); default $RAWQ_CATALOG")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--max-rows", type=int, default=5_000_000)
    ap.add_argument("--max-rss-gb", type=float, default=4.0)
    ap.add_argument("--adw-config", help="ADW login JSON for the folder lookup (default $RAWQ_ADW_CONFIG or "
                    "~/.config/edp_raw_query/adw.json)")
    ap.add_argument("--adw-dsn", help="override the config's dsn (or $RAWQ_ADW_DSN)")
    ap.add_argument("--refresh", action="store_true", help="look the folder up in ADW again (ignore the cache)")
    ap.add_argument("--export-catalog", metavar="PATH", help="write all active RAW folders from ADW to PATH and stop")
    a = ap.parse_args(argv)
    if not a.table and not (a.bucket and a.folder) and not a.export_catalog:
        ap.error("give a table name, --bucket and --folder, or --export-catalog")
    return a


def rss_watchdog(cap_gb: float) -> None:
    """Stop the process when resident memory passes the cap (Linux; shared VMs run Airflow/dbt too)."""
    if not os.path.exists("/proc/self/status"):
        return

    def run():
        while True:
            with open("/proc/self/status") as fh:
                kb = next((int(x.split()[1]) for x in fh if x.startswith("VmRSS:")), 0)
            if kb > cap_gb * 1024 * 1024:
                print(f"ABORT: RSS {kb / 1048576:.1f} GB > --max-rss-gb {cap_gb}", flush=True)
                _thread.interrupt_main()
                time.sleep(30)
                os._exit(3)
            time.sleep(2)
    threading.Thread(target=run, daemon=True).start()


def main(argv=None, db=None):
    a = parse(argv)
    t0 = time.time()
    if a.adw_dsn:
        os.environ["RAWQ_ADW_DSN"] = a.adw_dsn
    if a.export_catalog:
        n = export_catalog(a.export_catalog, a.adw_config, db)
        print("RAWQ " + json.dumps({"catalog": a.export_catalog, "tables": n}))
        return n
    if a.max_rss_gb and not a.auth.startswith("local:"):
        rss_watchdog(a.max_rss_gb)
    if a.bucket and a.folder:
        loc = {"bucket": a.bucket, "folder": a.folder.lstrip("/").rstrip("/") + "/"}
    else:
        loc = resolve(a.table, a.delta, a.catalog, a.adw_config, refresh=a.refresh, db=db)
    store = make_store(a.auth, **{k: v for k, v in (("config_file", a.oci_config), ("profile", a.profile),
                                                     ("region", a.region), ("namespace", a.namespace)) if v})
    summ = {"table": a.table, "bucket": loc["bucket"], "folder": loc["folder"]}
    if a.slices:
        _, info = list_files(store, loc["bucket"], loc["folder"], a.slice_from, a.slice_to, a.last, a.only)
        for s, i in info.items():
            print(f"{s}  files={i['files']:>6}  MB={i['bytes'] / 1e6:>10.1f}  success={'Y' if i['success'] else 'N'}"
                  + ("  _temporary" if i["temporary"] else ""))
        summ.update(slices=len(info), files=sum(i["files"] for i in info.values()),
                    gb=round(sum(i["bytes"] for i in info.values()) / 1e9, 2))
        print("RAWQ " + json.dumps(summ))
        return summ
    if a.schema:
        files, _ = list_files(store, loc["bucket"], loc["folder"], a.slice_from, a.slice_to, a.last, a.only)
        for g in schema_view(store, loc["bucket"], loc["folder"], files, a.threads):
            print(json.dumps(g))
        print("RAWQ " + json.dumps(summ))
        return summ
    out, st = run_query(store, loc["bucket"], loc["folder"], a.columns.split(",") if a.columns else None,
                        parse_filter(a.filter), a.hash, a.slice_from, a.slice_to, a.last, a.only, not a.no_rebase,
                        a.count, a.count_by.split(",") if a.count_by else None, a.limit, a.threads, a.max_rows,
                        a.latest_by.split(",") if a.latest_by else None)
    summ.update(st)
    summ["seconds"] = round(time.time() - t0, 1)
    if isinstance(out, pa.Table):
        show = a.show if a.show is not None else (0 if a.out else 10)
        if a.out:
            if a.out.endswith(".csv"):
                import pyarrow.csv as pcsv
                pcsv.write_csv(out, a.out)
            else:
                pq.write_table(out, a.out)
            summ["out"] = a.out
        if show:
            print(_fmt(out.slice(0, show)))
    print("RAWQ " + json.dumps(summ, default=str))
    return summ


def _fmt(t: pa.Table) -> str:
    """Plain text table (no pandas needed)."""
    cols = t.schema.names
    vals = [["" if v is None else str(v) for v in t[c].to_pylist()] for c in cols]
    w = [min(40, max([len(c)] + [len(v) for v in col])) for c, col in zip(cols, vals)]
    lines = [" | ".join(c[:x].ljust(x) for c, x in zip(cols, w))]
    for r in range(t.num_rows):
        lines.append(" | ".join(vals[i][r][:w[i]].ljust(w[i]) for i in range(len(cols))))
    return "\n".join(lines)


def cli():
    try:
        main()
    except QueryError as e:
        print("RAWQ " + json.dumps({"refused": str(e)}))
        sys.exit(2)


if __name__ == "__main__":
    cli()
