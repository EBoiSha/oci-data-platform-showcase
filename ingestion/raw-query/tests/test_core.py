"""Offline tests on a synthetic RAW folder (no OCI, no database).

Slices: a 1.0.0 slice (binary hash), a 2.x LEGACY slice (hex-string hash, new column, a pre-Gregorian date stored
Julian-rebased), a 2.x slice whose AMT column changed type. Run:  python -m pytest -q
"""
import hashlib
import os
import sys
from datetime import datetime
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from edp_raw_query import core as rq  # noqa: E402
from edp_raw_query.store import LocalStore  # noqa: E402

UNIX_JDN, DAY_US = 2440588, 86_400_000_000


def gregorian_to_julian_days(days):
    """What a Spark LEGACY write does to days before 1582-10-15 (reference for the tests)."""
    days = days.astype(np.int64)
    out = days.copy()
    m = days < rq.CUT_DAYS
    if m.any():
        dt = days[m].astype("datetime64[D]")
        y = dt.astype("datetime64[Y]").astype(np.int64) + 1970
        mo = dt.astype("datetime64[M]").astype(np.int64) % 12 + 1
        d = (dt - dt.astype("datetime64[M]")).astype(np.int64) + 1
        a = (14 - mo) // 12
        yy, mm = y + 4800 - a, mo + 12 * a - 3
        out[m] = d + (153 * mm + 2) // 5 + 365 * yy + yy // 4 - 32083 - UNIX_JDN
    return out


def gregorian_to_julian_micros(us):
    days = np.floor_divide(us, DAY_US)
    return gregorian_to_julian_days(days) * DAY_US + (us - days * DAY_US)

FOLDER = "raw/app/core/amnd/"
S1, S2, S3 = "2026-07-14-20-00-00", "2026-11-01-20-00-00", "2026-12-02-20-00-00"


def h(i, fmt):
    d = hashlib.md5(f"row{i}".encode()).digest()
    return d if fmt == "bin" else d.hex()


def put(root, sl, table, kv=None, name="part-00000-x-c000.snappy.parquet"):
    d = os.path.join(root, "prod", FOLDER, f"load_dt={sl}")
    os.makedirs(d, exist_ok=True)
    with pq.ParquetWriter(os.path.join(d, name), table.schema, use_deprecated_int96_timestamps=True,
                          store_schema=False) as w:
        w.write_table(table)
        if kv:
            w.add_key_value_metadata(kv)
    open(os.path.join(d, "_SUCCESS"), "wb").close()


@pytest.fixture()
def lake(tmp_path):
    root = str(tmp_path)
    t1 = pa.table({"CONTRACT_NO": [f"P{i}" for i in range(10)],
                   "AMND_DATE": pa.array([datetime(2026, 7, 1)] * 10, pa.timestamp("us")),
                   "AMT": pa.array([Decimal(i) for i in range(10)], pa.decimal128(38, 10)),
                   "EDP_ROW_HASH": pa.array([h(i, "bin") for i in range(10)], pa.binary())})
    put(root, S1, t1)
    old_date = datetime(1492, 3, 1, 12, 30)
    us = np.array([(old_date - datetime(1970, 1, 1)) // pa.scalar(1, pa.duration("us")).as_py()], np.int64)
    stored = int(gregorian_to_julian_micros(us)[0])           # what a LEGACY Spark write stores
    dates = pa.array([stored] + [int((datetime(2026, 11, 1) - datetime(1970, 1, 1)).total_seconds() * 1e6)] * 4,
                     pa.int64()).cast(pa.timestamp("us"))
    t2 = pa.table({"CONTRACT_NO": ["P1", "P2", "P3", "P11", "P12"], "AMND_DATE": dates,
                   "AMT": pa.array([Decimal(100 + i) for i in range(5)], pa.decimal128(38, 10)),
                   "NEW_COL": ["a", "b", "c", "d", "e"],
                   "EDP_ROW_HASH": [h(i, "hex") for i in (1, 2, 3, 11, 12)]})
    put(root, S2, t2, {"org.apache.spark.version": "3.5.0", "org.apache.spark.legacyINT96": ""})
    put(root, S2, t2.slice(0, 0), {"org.apache.spark.legacyINT96": ""}, name="part-00001-x-c000.snappy.parquet")
    t3 = pa.table({"CONTRACT_NO": ["P1", "P20"], "AMND_DATE": pa.array([datetime(2026, 12, 2)] * 2, pa.timestamp("us")),
                   "AMT": ["x1", "x2"], "NEW_COL": ["z", "y"], "EDP_ROW_HASH": [h(1, "hex") + "0", h(20, "hex")]})
    put(root, S3, t3)
    os.makedirs(os.path.join(root, "prod", FOLDER, f"load_dt={S3}", "_temporary"), exist_ok=True)
    open(os.path.join(root, "prod", FOLDER, f"load_dt={S3}", "_temporary", "junk.parquet"), "wb").close()
    return LocalStore(root), root, old_date


def q(store, **kw):
    return rq.run_query(store, "prod", FOLDER, threads=2, **kw)


def test_count_from_footers(lake):
    store, _, _ = lake
    n, st = q(store, count_only=True)
    assert n == 17 and st["slices"] == 3 and st["files"] == 4          # _temporary file is not a part file
    n, _ = q(store, count_only=True, slice_from="2026-11")
    assert n == 7
    n, _ = q(store, count_only=True, slice_to="2026-11")                 # prefix included
    assert n == 15
    n, _ = q(store, count_only=True, last=1)
    assert n == 2


def test_filter_across_formats(lake):
    store, _, _ = lake
    t, st = q(store, filter=rq.f("CONTRACT_NO") == "P1")
    assert t.num_rows == 3 and st["errors"] == []
    rows = {r["LOAD_DT"]: r for r in t.to_pylist()}
    assert rows[S1]["EDP_ROW_HASH"] == h(1, "hex") and rows[S1]["EDP_HASH_FMT"] == "1.0.0"
    assert rows[S2]["EDP_ROW_HASH"] == h(1, "hex") and rows[S2]["EDP_HASH_FMT"] == "2.x"
    assert rows[S1]["NEW_COL"] is None and rows[S2]["NEW_COL"] == "a"
    assert pa.types.is_string(t.schema.field("AMT").type)               # decimal vs string -> string
    assert t.column("LOAD_DT").to_pylist() == sorted(rows, reverse=True)  # newest first


def test_hash_lookup_in_binary_and_string_slices(lake):
    store, _, _ = lake
    t, _ = q(store, hash_value=h(2, "hex").upper())
    assert sorted(t.column("LOAD_DT").to_pylist()) == [S1, S2]
    t, _ = q(store, hash_value=h(20, "hex"))
    assert t.column("LOAD_DT").to_pylist() == [S3]


def test_missing_filter_column_skips_old_slice(lake):
    store, _, _ = lake
    t, st = q(store, filter=rq.f("NEW_COL") == "b", columns=["CONTRACT_NO"])
    assert t.to_pylist() == [{"CONTRACT_NO": "P2", "LOAD_DT": S2}]
    assert st["skipped_files"] == 1


def test_type_mismatch_is_reported_not_fatal(lake):
    store, _, _ = lake
    t, st = q(store, filter=rq.f("AMT") >= Decimal("100"), columns=["CONTRACT_NO"])
    assert t.num_rows == 5
    assert [e["slice"] for e in st["errors"]] == [S3]


def test_legacy_dates_read_like_spark(lake):
    store, _, old_date = lake
    t, _ = q(store, filter=rq.f("CONTRACT_NO") == "P1", columns=["AMND_DATE"], only=[S2])
    assert t.column("AMND_DATE").to_pylist() == [old_date]
    t, _ = q(store, filter=rq.f("AMND_DATE") < datetime(1600, 1, 1), columns=["CONTRACT_NO", "AMND_DATE"])
    assert t.to_pylist() == [{"CONTRACT_NO": "P1", "AMND_DATE": old_date, "LOAD_DT": S2}]
    t, _ = q(store, filter=rq.f("CONTRACT_NO") == "P1", columns=["AMND_DATE"], only=[S2], rebase=False)
    assert t.column("AMND_DATE").to_pylist() != [old_date]


def test_count_by_and_latest_by(lake):
    store, _, _ = lake
    t, _ = q(store, count_by=["LOAD_DT"])
    assert t.to_pylist() == [{"LOAD_DT": S1, "ROWS": 10}, {"LOAD_DT": S2, "ROWS": 5}, {"LOAD_DT": S3, "ROWS": 2}]
    t, _ = q(store, count_only=True, count_by=["NEW_COL"], filter=rq.f("CONTRACT_NO").isin(["P1", "P2"]))
    assert {r["NEW_COL"]: r["ROWS"] for r in t.to_pylist()} == {None: 2, "a": 1, "b": 1, "z": 1}
    t, _ = q(store, latest=["CONTRACT_NO"], columns=["CONTRACT_NO"], filter=rq.f("CONTRACT_NO").isin(["P1", "P2", "P5"]))
    assert {r["CONTRACT_NO"]: r["LOAD_DT"] for r in t.to_pylist()} == {"P1": S3, "P2": S2, "P5": S1}


def test_limit_and_max_rows(lake):
    store, _, _ = lake
    t, _ = q(store, limit=3)
    assert t.num_rows == 3
    with pytest.raises(rq.QueryError):
        q(store, max_rows=5)


def test_julian_gregorian_round_trip():
    # year 1 .. 2024; 1582-10-05..14 do not exist in the hybrid calendar (Spark maps them too), so not tested
    days = np.array([-719162, -500000, -200000, -141438, -141427, 0, 20000], np.int64)
    back = rq.julian_to_gregorian_days(gregorian_to_julian_days(days))
    assert back.tolist() == days.tolist()


def test_pick_context_and_resolve_cache(tmp_path):
    def row(tid, proj, schema, table, loc, ttype="INGESTION", host="oci://prod@examplens/"):
        return {"TABLE_ID": tid, "PROJECT_ID": proj, "SCHEMA_NAME": schema, "TABLE_NAME": table, "TABLE_TYPE": ttype,
                "HOST": host, "LOCATION": loc, "IS_ACTIVE": "Y"}
    rows = [row(1, "DAILY_20:00", "RAW_APP_CORE", "AMND", "/raw/app/core/amnd"),
            row(2, "DAILY_21:00", "RAW_APP_CORE", "AMND", "raw/app/core/amnd/"),      # same folder, other project
            row(3, "DAILY_20:00", "CORE", "AMND", "core-standby.acme.example", host="jdbc"),
            row(4, "OTHER", "RAW_APP_X", "AMND", "raw/app/x/amnd/")]
    assert rq.pick_context(rows, "RAW_APP_CORE.AMND")["folder"] == "raw/app/core/amnd/"
    with pytest.raises(rq.QueryError):
        rq.pick_context(rows, "AMND")

    class Cur:
        description = [(c,) for c in rows[0]]
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def execute(self, sql, **kw): self.sql = sql
        def fetchall(self): return [tuple(r.values()) for r in rows]

    class Db:
        calls = 0
        def cursor(self):
            Db.calls += 1
            return Cur()
    db = Db()
    a = rq.resolve("RAW_APP_CORE.AMND", db=db, cache_dir=str(tmp_path))
    b = rq.resolve("raw_app_core.amnd", db=db, cache_dir=str(tmp_path))
    assert a == b and a["bucket"] == "prod" and Db.calls == 1
    cat = str(tmp_path / "catalog.json")
    assert rq.export_catalog(cat, db=db) == 3
    assert rq.resolve("RAW_APP_X.AMND", catalog=cat, cache_dir=str(tmp_path / "x"))["folder"] == "raw/app/x/amnd/"
    with pytest.raises(rq.QueryError):
        rq.resolve("AMND", catalog=cat, cache_dir=str(tmp_path / "x"))


def test_cli_local(lake, tmp_path, capsys):
    _, root, _ = lake
    out = str(tmp_path / "res.parquet")
    s = rq.main(["--bucket", "prod", "--folder", FOLDER, "--auth", f"local:{root}", "--filter",
                 "f('CONTRACT_NO').isin(['P1','P11']) & (f('AMT') >= D('0'))", "--columns", "CONTRACT_NO",
                 "--out", out, "--max-rss-gb", "0"])
    assert s["rows"] == 3 and pq.read_table(out).num_rows == 3
    rq.main(["--bucket", "prod", "--folder", FOLDER, "--auth", f"local:{root}", "--schema", "--max-rss-gb", "0"])
    text = capsys.readouterr().out
    assert "NEW_COL string" in text and "AMT decimal128(38, 10) -> string" in text and "legacyINT96" in text
    for bad in ("f('A') == 1 and f('B') == 2", "__import__('os')", "f('A').__class__", "open('x')", "f('A') == 1;"):
        with pytest.raises(rq.QueryError):
            rq.parse_filter(bad)
    e = rq.parse_filter("(f('A') >= D('1.5')) | ~f('B').isin(['x', 'y']) & f('C').is_null() | (f('T') < datetime(2026, 1, 1))")
    assert "A" in str(e) and "is_null" in str(e)


def test_python_api_local(lake):
    _, root, _ = lake
    import edp_raw_query
    t = edp_raw_query.query(bucket="prod", folder="/" + FOLDER, store=f"local:{root}", columns=["CONTRACT_NO"],
                            filter=edp_raw_query.f("CONTRACT_NO") == "P1", latest_by=["CONTRACT_NO"])
    assert t.to_pylist() == [{"CONTRACT_NO": "P1", "LOAD_DT": S3}]
