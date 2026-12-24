#!/usr/bin/env python3
"""Spark-free re-make of one missed RAW slice (the postprocess-only backfill) on a VM, with pyarrow.

What the Spark postprocess (IngestionJobPostProcess 1.0.0) does:
    written = rows of the _DELTA slice whose EDP_ROW_HASH is in no part file of the RAW folder   (left_anti join)
Rows are passed through unchanged: same columns, same parquet physical types (INT96 timestamps stay INT96, read with
coerce_int96_timestamp_unit='us' so dates before 1677, e.g. pre-Gregorian years, do not overflow), the delta footer's
key-value metadata (org.apache.spark.*) copied, every column OPTIONAL as Spark writes it. No conversion, except the
LEGACY date rebase Spark backfills apply (run_conf *InWrite=LEGACY): when the delta was written
without it and the newest RAW slice carries org.apache.spark.legacyINT96/legacyDateTime, values before 1582-10-15
are rebased Gregorian -> Julian exactly as Spark does (UTC) and those footer keys are added (--rebase auto).
RAW slices without _SUCCESS are read, as Spark reads them (warning; --require-success refuses instead).
Proven equal to the Spark slice in a pilot (same rows, no value difference in any column).

Memory is O(delta): the delta's hashes as sorted (hi, lo) uint64 pairs (~40 bytes/row); RAW is streamed one part file
at a time, hash column only. About 50 bytes per delta row at peak.

Modes
  plan   read-only: listings, preflight, sizes.
  pilot  writes ONLY to --out-bucket/--out-prefix outside the RAW tree (scratch), for comparing with a Spark slice.
  live   writes the slice into the RAW folder itself, only with --confirm (without it: preflight, then stop).
         Preflight as 0.3.3: _DELTA slice has data + _SUCCESS, no _temporary; the RAW slice holds no data file and
         no _temporary (checked again right before the write); the whole RAW folder is used. With --db oracle also:
         ADW is the PRIMARY, the job's two context rows match --raw-folder/--delta-folder/--raw-table-id, no RUNNING
         audit row for the job; then an audit row RUNNING -> SUCCESS/ERROR (watermark untouched).
         Commit: ONE part file with if-none-match (never overwrites; an object is visible only once its upload is
         complete), then _SUCCESS. Then DBMS_CLOUD.SYNC_EXTERNAL_PART_TABLE (update_columns FALSE) on the RAW
         external table, and a row count of the slice through it.
         --db sqlfile (default) writes those ADW statements to <work-dir>/vmbf_<run>_adw.sql instead of running them.

Examples (PROD dbt VM, instance principal):
  python -I vm_raw_remake.py pilot --store oci --raw-bucket prod --raw-folder raw/app/core/amnd/ \
      --delta-folder raw/app/core/amnd_delta/ --slice 2026-06-22-20-01-52 --raw-max-slice 2026-11-23-10-42-54 \
      --out-bucket edp-dbt-airflow-prd --out-prefix vm_backfill_pilot/amnd/ --work-dir /var/tmp/vmbf
  python -I vm_raw_remake.py live --store oci --raw-bucket prod --raw-folder raw/app/core/x/ \
      --delta-folder raw/app/core/x_delta/ --slice <load_dt> --job-name DAILY_20:00.RAW_APP_CORE.X \
      --raw-table-id <id> --db sqlfile --work-dir /var/tmp/vmbf [--confirm]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import threading
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import _thread
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import adw  # noqa: E402
from objstore import make_store, open_parquet  # noqa: E402

HASH = "EDP_ROW_HASH"
LOCAL = timezone(timedelta(hours=1))
_log_fh = None


class Refused(Exception):
    pass


def log(msg: str) -> None:
    s = time.strftime("%Y-%m-%d %H:%M:%S ") + msg
    print(s, flush=True)
    if _log_fh:
        _log_fh.write(s + "\n"); _log_fh.flush()


def die(msg: str):
    raise Refused(msg)


def now_local() -> datetime:
    return datetime.now(LOCAL).replace(tzinfo=None, microsecond=0)


_ABORT: list[str] = []      # set by the RSS watchdog before it interrupts the main thread


def rss_watchdog(cap_gb: float) -> None:
    """Abort the whole process if resident memory passes the cap (the VM also runs Airflow and dbt)."""
    def run():
        over_since = None
        while True:
            try:
                with open("/proc/self/status") as f:
                    kb = next(int(l.split()[1]) for l in f if l.startswith("VmRSS:"))
            except (OSError, StopIteration):
                return
            if kb > cap_gb * 1024 * 1024:
                if over_since is None:
                    # first try a normal abort in the main thread, so live mode can still set its audit row to ERROR
                    _ABORT.append(f"RSS {kb / 1048576:.1f} GB > cap {cap_gb} GB (--max-rss-gb)")
                    log("ABORT: " + _ABORT[0]); over_since = time.time()
                    _thread.interrupt_main()
                elif time.time() - over_since > 60:
                    log("ABORT: still over the cap after 60 s, hard exit (live: audit row may stay RUNNING)")
                    os._exit(3)
            time.sleep(2)
    threading.Thread(target=run, daemon=True).start()


# ---------------------------------------------------------------------------------------------------- listings
def slice_of(folder: str, name: str) -> str | None:
    head = name[len(folder):].split("/", 1)[0]
    return head[len("load_dt="):] if head.startswith("load_dt=") else None


def is_part(folder: str, name: str) -> bool:
    rest = name[len(folder):]
    return name.endswith(".parquet") and not any(seg.startswith(("_", ".")) for seg in rest.split("/"))


def list_delta(store, bucket, delta_folder, sl):
    prefix = f"{delta_folder}load_dt={sl}/"
    objs = store.list(bucket, prefix)
    parts = [(n, s) for n, s in objs if is_part(delta_folder, n)]
    if not parts:
        die(f"_DELTA slice {prefix} has no part files")
    if not any(n == prefix + "_SUCCESS" for n, _ in objs):
        die(f"_DELTA slice {prefix} has no _SUCCESS")
    if any("_temporary" in n for n, _ in objs):
        die(f"_DELTA slice {prefix} has _temporary objects")
    return sorted(parts)


def target_problems(objs, raw_folder):
    data = [n for n, _ in objs if is_part(raw_folder, n)]
    probs = []
    if data:
        probs.append(f"the RAW slice already holds {len(data)} data file(s)")
    if any("_temporary" in n for n, _ in objs):
        probs.append("the RAW slice holds _temporary objects (clean it first)")
    return probs


def list_raw(store, bucket, raw_folder, sl, raw_max_slice, exclude, mode, require_success=False):
    objs = store.list(bucket, f"{raw_folder}load_dt=")
    succ = {slice_of(raw_folder, n) for n, _ in objs if n.endswith("/_SUCCESS")}
    temp = sorted({slice_of(raw_folder, n) for n, _ in objs if "_temporary" in n})
    files = [(slice_of(raw_folder, n), n, s) for n, s in objs if is_part(raw_folder, n)]
    target = [f for f in files if f[0] == sl]
    info = {"target_slice_files": len(target), "target_slice_success": sl in succ}
    if mode == "live":
        probs = target_problems([(n, s) for n, s in objs if slice_of(raw_folder, n) == sl], raw_folder)
        if probs:
            die("; ".join(probs))
    if temp:
        log(f"WARNING: slices with _temporary objects (Spark reads their committed files only): {temp}")
    keep, dropped = [], {}
    for f in files:
        why = ("target" if f[0] == sl else "excluded" if f[0] in exclude
               else "after --raw-max-slice" if raw_max_slice and f[0] > raw_max_slice else None)
        if why:
            dropped.setdefault(why, set()).add(f[0])
        else:
            keep.append(f)
    no_succ = sorted({f[0] for f in keep} - succ)
    info["slices_without_success"] = no_succ
    if no_succ:   # Spark's postprocess reads every part file of the folder, _SUCCESS or not: so do we
        if require_success:
            die(f"RAW slices without _SUCCESS: {no_succ[:10]} ({len(no_succ)}) and --require-success")
        log(f"WARNING: RAW slices without _SUCCESS, read like Spark does: {no_succ[:10]} ({len(no_succ)})")
    info["dropped"] = {k: sorted(v) for k, v in dropped.items()}
    return keep, info


# ---------------------------------------------------------------------------------------------------- hashes
def hilo(arr):
    """BinaryArray of 16-byte hashes -> (hi, lo) big-endian uint64 arrays."""
    arr = arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr
    if arr.null_count:
        raise ValueError("NULL EDP_ROW_HASH")
    if pa.types.is_large_binary(arr.type):
        arr = arr.cast(pa.binary())
    off = np.frombuffer(arr.buffers()[1], dtype=np.int32, count=len(arr) + 1, offset=arr.offset * 4)
    if not np.all(np.diff(off) == 16):
        raise ValueError("EDP_ROW_HASH not 16 bytes")
    data = np.frombuffer(arr.buffers()[2], dtype=np.uint8)[off[0]:off[-1]].reshape(-1, 16)
    return (data[:, :8].copy().view(">u8").ravel().astype(np.uint64),
            data[:, 8:].copy().view(">u8").ravel().astype(np.uint64))


_HEX = np.full(256, 255, dtype=np.uint8)
_HEX[np.frombuffer(b"0123456789", np.uint8)] = np.arange(10, dtype=np.uint8)
_HEX[np.frombuffer(b"abcdef", np.uint8)] = np.arange(10, 16, dtype=np.uint8)


def is_str(t) -> bool:
    return pa.types.is_string(t) or pa.types.is_large_string(t)


def hilo_str(arr):
    """StringArray hash -> (hi, lo). Spark compares the string as stored, so the key must be exact (case-sensitive):
    32 lowercase hex chars are decoded to their 16 bytes (vectorized); any other string is keyed by md5(its bytes)."""
    arr = arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr
    if arr.null_count:
        raise ValueError("NULL EDP_ROW_HASH")
    if pa.types.is_large_string(arr.type):
        arr = arr.cast(pa.string())
    n = len(arr)
    off = np.frombuffer(arr.buffers()[1], dtype=np.int32, count=n + 1, offset=arr.offset * 4)
    buf = np.frombuffer(arr.buffers()[2], dtype=np.uint8) if arr.buffers()[2] is not None else np.zeros(0, np.uint8)
    out = np.zeros((n, 16), dtype=np.uint8)
    ok = np.diff(off) == 32
    if ok.any():
        rows = np.nonzero(ok)[0]
        chars = buf[off[rows][:, None] + np.arange(32)]
        nib = _HEX[chars]
        good = (nib != 255).all(axis=1)
        out[rows[good]] = (nib[good, 0::2] << 4) | nib[good, 1::2]
        ok[rows[~good]] = False
    for r in np.nonzero(~ok)[0]:
        out[r] = np.frombuffer(hashlib.md5(buf[off[r]:off[r + 1]].tobytes()).digest(), np.uint8)
    return (out[:, :8].copy().view(">u8").ravel().astype(np.uint64),
            out[:, 8:].copy().view(">u8").ravel().astype(np.uint64))


def hash_key(arr, string: bool):
    return hilo_str(arr) if string else hilo(arr)


def hash_type(pf) -> pa.DataType | None:
    names = {n.upper(): n for n in pf.schema_arrow.names}
    return pf.schema_arrow.field(names[HASH]).type if HASH in names else None


# ---------------------------------------------------------------------------------------------------- date rebase
LEGACY_KEYS = (b"org.apache.spark.legacyINT96", b"org.apache.spark.legacyDateTime")
DAY_US = 86_400_000_000
CUT_DAYS = -141427                    # 1582-10-15, first day of the Gregorian calendar, days since 1970-01-01
UNIX_JDN = 2440588                    # Julian Day Number of 1970-01-01


def gregorian_to_julian_days(days: np.ndarray) -> np.ndarray:
    """Spark's rebaseGregorianToJulianDays for days before 1582-10-15 (session time zone UTC): keep the proleptic
    Gregorian year/month/day, re-read them in the Julian calendar. Later days are unchanged."""
    days = days.astype(np.int64)
    out = days.copy()
    m = days < CUT_DAYS
    if m.any():
        dt = days[m].astype("datetime64[D]")
        y = dt.astype("datetime64[Y]").astype(np.int64) + 1970
        mo = dt.astype("datetime64[M]").astype(np.int64) % 12 + 1
        d = (dt - dt.astype("datetime64[M]")).astype(np.int64) + 1
        a = (14 - mo) // 12
        yy = y + 4800 - a
        mm = mo + 12 * a - 3
        jdn = d + (153 * mm + 2) // 5 + 365 * yy + yy // 4 - 32083      # Julian calendar -> Julian Day Number
        out[m] = jdn - UNIX_JDN
    return out


def gregorian_to_julian_micros(us: np.ndarray) -> np.ndarray:
    """Spark's rebaseGregorianToJulianMicros (UTC): same fields, the date part re-read in the Julian calendar."""
    us = us.astype(np.int64)
    days = np.floor_divide(us, DAY_US)
    tod = us - days * DAY_US
    return gregorian_to_julian_days(days) * DAY_US + tod


def _rebase_array(arr):
    arr = arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr
    is_date = pa.types.is_date32(arr.type)
    if not is_date and arr.type.unit != "us":
        raise ValueError(f"rebase expects timestamp[us] (read with coerce_int96_timestamp_unit='us'), got {arr.type}")
    ints = arr.cast(pa.int32() if is_date else pa.int64())
    valid = ~np.asarray(ints.is_null().to_numpy(zero_copy_only=False))
    vals = np.asarray(ints.fill_null(0).to_numpy(zero_copy_only=False))
    new = gregorian_to_julian_days(vals) if is_date else gregorian_to_julian_micros(vals)
    return pa.array(new.astype(np.int32 if is_date else np.int64), mask=~valid).cast(arr.type)


def rebase_table(t: pa.Table, cols) -> pa.Table:
    for c in cols:
        t = t.set_column(t.schema.get_field_index(c), t.schema.field(c), _rebase_array(t[c]))
    return t


def count_pre1582(pfs, cols):
    """Aggregate only: number of values before 1582-10-15 per date/timestamp column of the delta."""
    out = {}
    for c in cols:
        n = 0
        for pf in pfs:
            for g in range(pf.metadata.num_row_groups):
                arr = pf.read_row_group(g, columns=[c])[c].combine_chunks()
                ints = arr.cast(pa.int32() if pa.types.is_date32(arr.type) else pa.int64())
                cut = CUT_DAYS if pa.types.is_date32(arr.type) else CUT_DAYS * DAY_US
                n += int(np.count_nonzero(np.asarray(ints.fill_null(0).to_numpy(zero_copy_only=False)) < cut))
        if n:
            out[c] = n
    return out


# ---------------------------------------------------------------------------------------------------- args
def parse(argv):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["plan", "pilot", "live"])
    ap.add_argument("--store", default="oci", help="oci | oci-key | local:<folder>")
    ap.add_argument("--raw-bucket", required=True)
    ap.add_argument("--raw-folder", required=True, help="e.g. raw/app/core/amnd/")
    ap.add_argument("--delta-folder", required=True, help="e.g. raw/app/core/amnd_delta/")
    ap.add_argument("--slice", required=True, help="load_dt, e.g. 2026-06-22-20-01-52")
    ap.add_argument("--raw-max-slice", help="plan/pilot: ignore RAW slices with load_dt above this")
    ap.add_argument("--exclude-slice", action="append", default=[], help="plan/pilot only")
    ap.add_argument("--out-bucket", help="pilot")
    ap.add_argument("--out-prefix", help="pilot: slice lands in <out-prefix>load_dt=<slice>/")
    ap.add_argument("--replace-scratch", action="store_true", help="pilot: delete an earlier pilot output first")
    ap.add_argument("--job-name", help="live: PROJECT.SCHEMA.TABLE of the RAW job, e.g. DAILY_20:00.RAW_APP_CORE.AMND")
    ap.add_argument("--raw-table-id", type=int, help="live: TABLE_ID of the RAW (INGESTION) context row")
    ap.add_argument("--confirm", action="store_true", help="live: really write (else preflight only)")
    ap.add_argument("--db", default="sqlfile", choices=["sqlfile", "oracle"], help="live: how the ADW steps run")
    ap.add_argument("--audit-owner", default="ETLUSER")
    ap.add_argument("--adw-dsn"); ap.add_argument("--adw-user"); ap.add_argument("--adw-password-file")
    ap.add_argument("--adw-config-dir"); ap.add_argument("--adw-wallet-password-file")
    ap.add_argument("--work-dir", default="/var/tmp/vmbf")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--max-rss-gb", type=float, default=8.0)
    ap.add_argument("--delta-bucket", help="pilot/plan only: read the _DELTA slice from this bucket (e.g. a "
                    "vm_extract.py scratch output) instead of --raw-bucket")
    ap.add_argument("--require-success", action="store_true", help="refuse when a RAW slice has no _SUCCESS")
    ap.add_argument("--rebase", default="auto", choices=["auto", "legacy", "none"],
                    help="pre-1582 dates: auto = LEGACY rebase when the delta has no legacy flag and the newest RAW "
                         "slice has one (what Spark backfills write); none = pass-through")
    a = ap.parse_args(argv)
    for f in ("raw_folder", "delta_folder"):
        if not getattr(a, f).endswith("/"):
            ap.error(f"--{f.replace('_', '-')} must end with /")
    if a.mode == "pilot":
        if not (a.out_bucket and a.out_prefix and a.out_prefix.endswith("/")):
            ap.error("pilot needs --out-bucket and --out-prefix ending with /")
        if a.out_bucket == a.raw_bucket and a.out_prefix.startswith(("raw/", a.raw_folder, a.delta_folder)):
            ap.error("pilot output must not be inside the RAW tree")
    if a.mode == "live":
        if a.raw_max_slice or a.exclude_slice or a.out_bucket or a.out_prefix or a.replace_scratch or a.delta_bucket:
            ap.error("live uses the whole RAW folder and writes into it: no --raw-max-slice/--exclude-slice/--out-*")
        if not (a.job_name and a.job_name.count(".") == 2 and a.raw_table_id):
            ap.error("live needs --job-name PROJECT.SCHEMA.TABLE and --raw-table-id")
        if a.db == "oracle" and not (a.adw_dsn and a.adw_user and a.adw_password_file):
            ap.error("--db oracle needs --adw-dsn, --adw-user, --adw-password-file")
        a.out_bucket, a.out_prefix = a.raw_bucket, a.raw_folder
    return a


# ---------------------------------------------------------------------------------------------------- main
def main(argv=None):
    global _log_fh
    a = parse(argv)
    run_id = time.strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    os.makedirs(a.work_dir, exist_ok=True)
    _log_fh = open(os.path.join(a.work_dir, f"vmbf_{run_id}.log"), "w")
    rss_watchdog(a.max_rss_gb)
    s = {"run_id": run_id, "mode": a.mode, "slice": a.slice, "raw_folder": a.raw_folder,
         "delta_folder": a.delta_folder, "raw_max_slice": a.raw_max_slice, "job_name": a.job_name, "confirm": a.confirm}
    log(f"run {run_id} mode={a.mode} slice={a.slice} raw={a.raw_bucket}/{a.raw_folder}")
    db = None
    task_run_id = f"VMBF_{run_id}:{a.raw_table_id}"
    try:
        store = make_store(a.store)
        if a.mode == "live":
            db = open_db(a, run_id, s)
        p = prepare(a, store, s)
        if a.mode == "plan" or (a.mode == "live" and not a.confirm):
            if a.mode == "live":
                log("live preflight passed; nothing written (no --confirm)")
            return finish(a, None, s)
        if a.mode == "pilot":
            write(a, store, s, run_id, p)
            return finish(a, store, s)
        # live + confirm: audit RUNNING, write, audit SUCCESS, sync; audit ERROR on any failure after the start
        _, schema, table = adw.split_job(a.job_name)
        start = now_local()
        db.start(task_run_id, a.raw_table_id, a.job_name, start)
        s.update({"audit_task_run_id": task_run_id, "audit_start": str(start)})
        try:
            write(a, store, s, run_id, p)
        except BaseException as e:
            msg = f"aborted: {_ABORT[0]}" if _ABORT and isinstance(e, KeyboardInterrupt) else f"{type(e).__name__}: {e}"
            db.end(task_run_id, now_local(), "ERROR", p["n_delta"], None, msg)
            raise
        db.end(task_run_id, now_local(), "SUCCESS", p["n_delta"], s["written_rows"], None)
        db.expect_rows = s["written_rows"]
        db.sync(schema, table)
        n = db.count_slice(schema, table, a.slice)
        if n is not None:
            s["ext_table_slice_rows"] = n
            if n != s["written_rows"]:
                log(f"WARNING: {schema}.{table} shows {n:,} rows for the slice, written {s['written_rows']:,}")
        return finish(a, None, s)
    except Refused as e:
        s["refused"] = str(e)
        log("REFUSED: " + str(e))
        finish(a, None, s)
        raise SystemExit(2)
    finally:
        if db is not None:
            db.close(sql_header(a, s) if a.db == "sqlfile" else None)
            if a.db == "sqlfile":
                log(f"ADW statements for the operator: {db.path}")


def open_db(a, run_id, s):
    if a.db == "sqlfile":
        db = adw.SqlFileDb(os.path.join(a.work_dir, f"vmbf_{run_id}_adw.sql"), a.audit_owner)
    else:
        db = adw.OracleDb(a.adw_dsn, a.adw_user, a.adw_password_file, a.adw_config_dir,
                          a.adw_wallet_password_file, a.audit_owner)
        name, role = db.describe()
        s["adw"] = f"{name} {role}"
        if role != "PRIMARY":
            db.close(); die(f"ADW {name} is {role}, not PRIMARY (Frankfurt is the standby): connect to the primary")
    s["db"] = a.db
    rows = db.context(a.job_name)
    if rows is not None:
        raw_row, probs = adw.expected_context(rows, a.job_name, a.raw_bucket, a.raw_folder, a.delta_folder)
        if not probs and int(raw_row["TABLE_ID"]) != a.raw_table_id:
            probs.append(f"RAW TABLE_ID is {raw_row['TABLE_ID']}, not {a.raw_table_id}")
        if probs:
            die("context check: " + "; ".join(probs))
    n_running = db.running(a.job_name)
    if n_running:
        die(f"{n_running} RUNNING audit row(s) for {a.job_name}")
    return db


def sql_header(a, s):
    state = ("REFUSED, nothing written: " + s["refused"]) if s.get("refused") else \
        ("slice WRITTEN, run these now" if s.get("out") else
         "write FAILED, nothing committed: run the audit statement (ERROR) only" if s.get("audit_task_run_id")
         else "preflight only, nothing written")
    return (f"-- VM re-make {s['run_id']} | {a.job_name} | slice {a.slice} | TABLE_ID {a.raw_table_id}\n"
            f"-- {state}\n-- RAW {a.raw_bucket}/{a.raw_folder}  DELTA {a.delta_folder}\n"
            f"-- delta rows {s.get('delta_rows')}  written {s.get('written_rows')}\n"
            "-- Run on the PRIMARY PROD ADW, one statement at a time; stop if a check differs.\n"
            "SELECT SYS_CONTEXT('USERENV','DB_NAME') db, SYS_CONTEXT('USERENV','DATABASE_ROLE') role FROM dual;\n")


def prepare(a, store, s):
    t0 = time.time()
    if a.mode == "pilot":
        existing = store.list(a.out_bucket, f"{a.out_prefix}load_dt={a.slice}/")
        if existing and not a.replace_scratch:
            die(f"{a.out_bucket}/{a.out_prefix}load_dt={a.slice}/ is not empty ({len(existing)} objects); "
                "use --replace-scratch")
    delta_parts = list_delta(store, a.delta_bucket or a.raw_bucket, a.delta_folder, a.slice)
    raw_files, raw_info = list_raw(store, a.raw_bucket, a.raw_folder, a.slice, a.raw_max_slice,
                                   set(a.exclude_slice), a.mode, a.require_success)
    raw_slices = sorted({f[0] for f in raw_files})
    s.update(raw_info)
    s.update({"delta_part_files": len(delta_parts), "delta_bytes": sum(x for _, x in delta_parts),
              "raw_slices": len(raw_slices), "raw_first": raw_slices[0] if raw_slices else None,
              "raw_last": raw_slices[-1] if raw_slices else None, "raw_part_files": len(raw_files),
              "raw_bytes": sum(f[2] for f in raw_files)})
    log(f"delta: {len(delta_parts)} part files, {s['delta_bytes']:,} bytes; RAW: {len(raw_slices)} slices "
        f"({s['raw_first']} .. {s['raw_last']}), {len(raw_files):,} part files, {s['raw_bytes']:,} bytes; "
        f"dropped {raw_info['dropped']}")
    pfs = [open_parquet(store, a.delta_bucket or a.raw_bucket, n, x, coerce_int96_timestamp_unit="us")
           for n, x in delta_parts]
    schema0 = pfs[0].schema_arrow
    for pf in pfs[1:]:
        if not pf.schema_arrow.equals(schema0, check_metadata=False):
            die("delta part files have different schemas")
    ht = hash_type(pfs[0])
    if ht is None or not (pa.types.is_binary(ht) or pa.types.is_large_binary(ht) or is_str(ht)):
        die(f"delta {HASH} is {ht}, only binary or string is supported")
    phys = {pfs[0].schema.column(i).name: pfs[0].schema.column(i).physical_type for i in range(len(pfs[0].schema))}
    ts_phys = {phys[f.name] for f in schema0 if pa.types.is_timestamp(f.type)}
    if len(ts_phys) > 1:
        die(f"mixed timestamp encodings in delta: {ts_phys}")
    kv = {k: v for k, v in (pfs[0].metadata.metadata or {}).items() if k != b"ARROW:schema"}
    comp = pfs[0].metadata.row_group(0).column(0).compression if pfs[0].metadata.num_row_groups else "SNAPPY"
    n_delta = sum(pf.metadata.num_rows for pf in pfs)
    # --- date rebase: match what Spark writes today (run_conf *InWrite=LEGACY)
    delta_legacy = {k: v for k, v in kv.items() if k in LEGACY_KEYS}
    newest = max(raw_files, key=lambda f: (f[0], f[1])) if raw_files else None
    raw_kv = dict(open_parquet(store, a.raw_bucket, newest[1], newest[2]).metadata.metadata or {}) if newest else {}
    raw_legacy = {k: v for k, v in raw_kv.items() if k in LEGACY_KEYS}
    if a.rebase == "none" or delta_legacy:
        rebase, add_kv = "none", {}
    elif a.rebase == "legacy" or raw_legacy:
        rebase, add_kv = "legacy", (raw_legacy or {k: b"" for k in LEGACY_KEYS})
    else:
        rebase, add_kv = "none", {}
    ts_cols = [f.name for f in schema0 if pa.types.is_timestamp(f.type) or pa.types.is_date32(f.type)]
    s.update({"delta_legacy_keys": sorted(k.decode() for k in delta_legacy),
              "raw_newest_slice": newest[0] if newest else None,
              "raw_newest_legacy_keys": sorted(k.decode() for k in raw_legacy), "rebase": rebase})
    if rebase == "legacy" or a.mode == "plan":
        s["pre1582_values"] = count_pre1582(pfs, ts_cols)
        log(f"pre-1582 values in the delta (rebased when rebase=legacy): {s['pre1582_values']}")
    log(f"rebase {rebase}: delta legacy keys {s['delta_legacy_keys']}, newest RAW slice {s['raw_newest_slice']} "
        f"legacy keys {s['raw_newest_legacy_keys']}")
    s.update({"delta_rows": n_delta, "delta_columns": len(schema0), "timestamps": sorted(ts_phys),
              "compression": comp, "footer_keys": sorted(k.decode() for k in kv),
              "preflight_s": round(time.time() - t0, 1)})
    log(f"delta rows {n_delta:,}, {len(schema0)} columns, timestamps {sorted(ts_phys)}, {comp}, "
        f"footer keys {s['footer_keys']}")
    return {"pfs": pfs, "schema0": schema0, "kv": kv, "kv_out": {**kv, **add_kv}, "rebase": rebase,
            "ts_cols": ts_cols, "comp": comp, "int96": ts_phys == {"INT96"},
            "dec_int": any(phys.get(f.name) in ("INT32", "INT64") for f in schema0
                           if pa.types.is_decimal(f.type) and f.type.precision <= 18), "phys": phys,
            "n_delta": n_delta, "raw_files": raw_files, "hash_string": is_str(ht)}


def write(a, store, s, run_id, p):
    t0 = time.time()
    pfs, n_delta, raw_files = p["pfs"], p["n_delta"], p["raw_files"]
    out_slice = f"{a.out_prefix}load_dt={a.slice}/"
    # --- pass 1: delta hashes, sorted; every RAW part file's hashes looked up
    his, los = [], []
    for pf in pfs:
        for g in range(pf.metadata.num_row_groups):
            h, l = hash_key(pf.read_row_group(g, columns=[HASH])[HASH], p["hash_string"]); his.append(h); los.append(l)
    hi = np.concatenate(his); lo = np.concatenate(los); del his, los
    idx = np.lexsort((lo, hi)).astype(np.int64)
    hi_s, lo_s = hi[idx], lo[idx]; del hi, lo
    dup = int(np.count_nonzero((hi_s[1:] == hi_s[:-1]) & (lo_s[1:] == lo_s[:-1])))
    log(f"pass 1: {n_delta:,} delta hashes ({'string' if p['hash_string'] else 'binary'}) sorted, {dup:,} duplicates")
    found = np.zeros(n_delta, dtype=bool)
    lock = threading.Lock()
    stats = {"string": set(), "no_hash": set(), "hits": {}}

    def match(name, qh, ql):
        """Mark the delta hashes found in one batch of RAW hashes (read-only search, update under the lock)."""
        left = np.searchsorted(hi_s, qh, "left"); right = np.searchsorted(hi_s, qh, "right")
        cnt = right - left
        with lock:
            p1 = left[cnt == 1][lo_s[left[cnt == 1]] == ql[cnt == 1]]
            hit = int(np.count_nonzero(~found[p1])); found[p1] = True
            for j in np.nonzero(cnt > 1)[0]:
                for q in range(left[j], right[j]):
                    if lo_s[q] == ql[j] and not found[q]:
                        found[q] = True; hit += 1
            if hit:
                stats["hits"][name] = stats["hits"].get(name, 0) + hit

    def one(f):
        pf = open_parquet(store, a.raw_bucket, f[1], f[2])
        t = hash_type(pf)
        if t is None:
            return f, "no_hash"
        if is_str(t) != p["hash_string"]:
            return f, "string"          # Spark compares as stored: a string hash never matches a binary one
        # one row group at a time: a seed slice can be one multi-GB file (several GB, over 100M rows);
        # reading its whole hash column plus the search arrays needs > 8 GB (--max-rss-gb)
        for g in range(pf.metadata.num_row_groups):
            col = pf.read_row_group(g, columns=[HASH])[HASH]
            if len(col):
                match(f[0], *hash_key(col, p["hash_string"]))
        return f, None

    def results():
        # bounded window of pending files; each thread searches its own file's hashes (nothing is kept per file)
        it, pending = iter(raw_files), set()
        with ThreadPoolExecutor(a.threads) as ex:
            while True:
                while len(pending) < a.threads * 4:
                    f = next(it, None)
                    if f is None:
                        break
                    pending.add(ex.submit(one, f))
                if not pending:
                    return
                finished, pending = wait(pending, return_when=FIRST_COMPLETED)
                for fut in finished:
                    yield fut.result()

    done = 0
    for f, kind in results():
        done += 1
        if kind:
            stats[kind].add(f[0])
        if done % 2000 == 0:
            log(f"pass 1: {done:,}/{len(raw_files):,} RAW files, found {int(found.sum()):,}")
    w = np.zeros(n_delta, dtype=bool); w[idx[~found]] = True
    n_w = int(w.sum())
    del hi_s, lo_s, idx, found
    s.update({"written_rows": n_w, "delta_duplicate_hashes": dup, "string_hash_slices": sorted(stats["string"]),
              "no_hash_slices": sorted(stats["no_hash"]),
              "hits_by_slice_top": dict(sorted(stats["hits"].items(), key=lambda x: -x[1])[:10])})
    log(f"pass 1 done: written {n_w:,} of {n_delta:,}; slices with the other hash type (never match) "
        f"{s['string_hash_slices']}")

    # --- pass 2: the kept rows, unchanged, to a local file
    os.makedirs(os.path.join(a.work_dir, run_id), exist_ok=True)
    fname = f"part-00000-vmbf-{run_id}-c000.{p['comp'].lower()}.parquet"
    local = os.path.join(a.work_dir, run_id, fname)
    kv = p["kv_out"]
    # Spark writes every column OPTIONAL (dataSchema.asNullable), even when the delta has it REQUIRED
    wschema = pa.schema([f.with_nullable(True) for f in p["schema0"]], metadata=kv)
    writer = pq.ParquetWriter(local, wschema, store_schema=False, compression=p["comp"].lower(),
                              use_deprecated_int96_timestamps=p["int96"], write_statistics=True,
                              **({"store_decimal_as_integer": True} if p["dec_int"] else {}))
    off = 0
    with writer:
        for pf in pfs:
            for g in range(pf.metadata.num_row_groups):
                t = pf.read_row_group(g)
                m = w[off:off + t.num_rows]; off += t.num_rows
                if m.any():
                    t = t.filter(pa.array(m))
                    if p["rebase"] == "legacy":
                        t = rebase_table(t, p["ts_cols"])
                    writer.write_table(t.cast(wschema))
        if kv:   # footer: the delta's key-values, no ARROW:schema
            writer.add_key_value_metadata({k.decode(): v.decode() for k, v in kv.items()})
    if off != n_delta:
        die(f"row walk mismatch {off} != {n_delta}")
    check = pq.ParquetFile(local, coerce_int96_timestamp_unit="us")
    if check.metadata.num_rows != n_w:
        die(f"local file has {check.metadata.num_rows} rows, expected {n_w}")
    if dict(check.metadata.metadata or {}) != kv:
        die("footer key-values of the written file differ from the delta's")
    probs = [c for c in p["phys"] if n_w and check.schema.column(check.schema_arrow.get_field_index(c)).physical_type
             != p["phys"][c]]
    if probs:
        die(f"physical types of the written file differ from the delta's: {probs}")
    s["local_file_bytes"] = os.path.getsize(local)
    log(f"pass 2 done: {n_w:,} rows -> {local} ({s['local_file_bytes']:,} bytes)")

    # --- commit: one object, never overwriting; then _SUCCESS
    if a.mode == "pilot" and a.replace_scratch:
        for n, _ in store.list(a.out_bucket, out_slice):
            store.delete(a.out_bucket, n)
    if a.mode == "live":   # re-check right before the write: the slice may have been filled meanwhile
        probs = target_problems(store.list(a.out_bucket, out_slice), a.raw_folder)
        if probs:
            die("RAW slice changed during the run: " + "; ".join(probs))
    if n_w:
        store.put_new(a.out_bucket, out_slice + fname, local)
    if not any(n == out_slice + "_SUCCESS" for n, _ in store.list(a.out_bucket, out_slice)):
        store.put_bytes(a.out_bucket, out_slice + "_SUCCESS", b"")
    os.remove(local)
    s.update({"out": f"{a.out_bucket}/{out_slice}{fname if n_w else ''}", "write_s": round(time.time() - t0, 1)})
    log(f"committed {s['out']}")


def finish(a, store, s):
    path = os.path.join(a.work_dir, f"vmbf_{s['run_id']}.json")
    with open(path, "w") as f:
        json.dump(s, f, indent=1, default=str)
    if store is not None and a.mode == "pilot":
        store.put_bytes(a.out_bucket, f"{a.out_prefix}_vmbf_runs/{s['run_id']}.json",
                        json.dumps(s, indent=1, default=str).encode())
    # one short line: Run Command output is cut at ~1 KB
    print("VMBF_RESULT " + json.dumps({k: s.get(k) for k in
          ("run_id", "mode", "delta_rows", "written_rows", "raw_slices", "raw_part_files", "write_s", "out",
           "refused")}))
    return s


if __name__ == "__main__":
    main()
