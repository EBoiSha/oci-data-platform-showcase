"""Offline test of vm_raw_remake.py + compare_slices.py on a synthetic lake in a temp folder (no OCI, no database).

Covers: anti-join against every RAW slice, --raw-max-slice / target-slice exclusion, a hex-string-hash slice (never
matches, like Spark), INT96 timestamps with pre-Gregorian (year 1492) and year-1 values passed through unchanged, decimal(38,10),
footer key-values copied, pilot output guard. Run:  python -m pytest -q tools/vm_backfill
"""
import hashlib
import os
import sys
import tempfile
from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare_slices  # noqa: E402
import vm_raw_remake  # noqa: E402

SCHEMA = pa.schema([pa.field("CONTRACT_NO", pa.string(), nullable=False), ("AMND_DATE", pa.timestamp("us")),
                    ("ORA_ROWSCN", pa.decimal128(38, 10)), ("EDP_ROW_HASH", pa.binary())])
KV = {b"org.apache.spark.version": b"3.5.0"}          # a delta written before 01-12-2026: no legacy flag
SLICE = "2026-06-22-20-01-52"


def rows(ids, when=datetime(2026, 6, 22, 10, 0)):
    return [{"CONTRACT_NO": f"P{i}", "AMND_DATE": when, "ORA_ROWSCN": Decimal(f"{1000 + i}.0000000000"),
             "EDP_ROW_HASH": hashlib.md5(f"row{i}".encode()).digest()} for i in ids]


def write(root, bucket, prefix, recs, schema=SCHEMA, success=True, name="part-00000-x-c000.snappy.parquet",
          row_group_size=None, dec_int=False):
    d = os.path.join(root, bucket, prefix)
    os.makedirs(d, exist_ok=True)
    t = pa.Table.from_pylist(recs, schema=schema)
    with pq.ParquetWriter(os.path.join(d, name), schema, use_deprecated_int96_timestamps=True, compression="snappy",
                          store_schema=False, **({"store_decimal_as_integer": True} if dec_int else {})) as w:
        # footer like Spark: key-values, no ARROW:schema; dec_int = Spark non-legacy decimals (INT32/INT64 for p <= 18)
        w.write_table(t, row_group_size=row_group_size)
        w.add_key_value_metadata({k.decode(): v.decode() for k, v in KV.items()})
    if success:
        open(os.path.join(d, "_SUCCESS"), "wb").close()


@pytest.fixture()
def lake():
    root = tempfile.mkdtemp()
    raw, dl = "raw/app/core/amnd/", "raw/app/core/amnd_delta/"
    # delta 0..99, with odd dates: year 1492, and year 1
    d = rows(range(100))
    d[3]["AMND_DATE"] = datetime(1492, 3, 1, 12, 30)
    d[4]["AMND_DATE"] = datetime(1, 1, 1)
    d[5]["AMND_DATE"] = None
    write(root, "prod", f"{dl}load_dt={SLICE}/", d[:60], name="part-00000-a-c000.snappy.parquet")
    write(root, "prod", f"{dl}load_dt={SLICE}/", d[60:], name="part-00001-a-c000.snappy.parquet")
    # RAW: 0..49 before, 90..94 after (but before max ldt), 95..99 after max ldt (must be ignored)
    write(root, "prod", f"{raw}load_dt=2026-06-21-20-00-41/", rows(range(0, 50)))
    write(root, "prod", f"{raw}load_dt=2026-07-01-20-00-00/", rows(range(90, 95)))
    write(root, "prod", f"{raw}load_dt=2026-12-01-00-30-00/", rows(range(95, 100)))
    # re-seed slice with hex-string hashes for 50..59: Spark never matches them
    hs = pa.schema([("CONTRACT_NO", pa.string()), ("EDP_ROW_HASH", pa.string())])
    write(root, "prod", f"{raw}load_dt=2026-02-26-15-25-23/",
          [{"CONTRACT_NO": r["CONTRACT_NO"], "EDP_ROW_HASH": r["EDP_ROW_HASH"].hex()} for r in rows(range(50, 60))], hs)
    # the slice Spark already wrote (the reference): what is expected
    expected = d[50:90] + d[95:100]
    expected = [r for r in d if r["CONTRACT_NO"] in {e["CONTRACT_NO"] for e in expected}]
    return root, raw, dl, expected


def args(root, raw, dl, *extra):
    return ["pilot", "--store", f"local:{root}", "--raw-bucket", "prod", "--raw-folder", raw, "--delta-folder", dl,
            "--slice", SLICE, "--raw-max-slice", "2026-11-23-10-42-54", "--out-bucket", "scratch",
            "--out-prefix", "vm_backfill_pilot/amnd/", "--work-dir", os.path.join(root, "work"), *extra]


def test_pilot_matches_expected(lake):
    root, raw, dl, expected = lake
    # the live RAW slice exists already (Spark wrote it); the pilot must ignore it as a RAW input
    spark_schema = pa.schema([f.with_nullable(True) for f in SCHEMA])          # Spark writes every column OPTIONAL
    write(root, "prod", f"{raw}load_dt={SLICE}/", expected, spark_schema, name="part-00000-spark-c000.snappy.parquet")
    s = vm_raw_remake.main(args(root, raw, dl))
    assert s["delta_rows"] == 100 and s["written_rows"] == 45
    assert s["string_hash_slices"] == ["2026-02-26-15-25-23"]
    assert s["dropped"] == {"target": [SLICE], "after --raw-max-slice": ["2026-12-01-00-30-00"]}
    out = f"scratch:vm_backfill_pilot/amnd/load_dt={SLICE}/"
    assert compare_slices.main(["--store", f"local:{root}", "--a", f"prod:{raw}load_dt={SLICE}/", "--b", out]) == 0
    f = [n for n in os.listdir(os.path.join(root, "scratch", "vm_backfill_pilot/amnd", f"load_dt={SLICE}"))]
    assert "_SUCCESS" in f
    p = [n for n in f if n.endswith(".parquet")][0]
    pf = pq.ParquetFile(os.path.join(root, "scratch", "vm_backfill_pilot/amnd", f"load_dt={SLICE}", p),
                        coerce_int96_timestamp_unit="us")
    assert pf.schema.column(1).physical_type == "INT96"
    assert all(f.nullable for f in pf.schema_arrow)                   # OPTIONAL like Spark, delta had REQUIRED
    assert pf.metadata.metadata[b"org.apache.spark.version"] == b"3.5.0"
    assert b"ARROW:schema" not in pf.metadata.metadata
    dates = pf.read(columns=["CONTRACT_NO", "AMND_DATE"]).to_pylist()
    assert {"CONTRACT_NO": "P3", "AMND_DATE": datetime(1492, 3, 1, 12, 30)} not in dates   # 3 is in RAW: dropped
    assert not any(r["CONTRACT_NO"] in ("P3", "P4", "P5") for r in dates)


def test_raw_file_with_many_row_groups(lake):
    # a seed slice can be one multi-GB file: its hashes are searched one row group at a time
    root, raw, dl, expected = lake
    write(root, "prod", f"{raw}load_dt=2026-06-21-20-00-41/", rows(range(0, 50)), row_group_size=7)
    assert pq.ParquetFile(os.path.join(root, "prod", raw, "load_dt=2026-06-21-20-00-41",
                                       "part-00000-x-c000.snappy.parquet")).metadata.num_row_groups == 8
    s = vm_raw_remake.main(args(root, raw, dl))
    assert s["delta_rows"] == 100 and s["written_rows"] == 45
    assert s["hits_by_slice_top"]["2026-06-21-20-00-41"] == 50


def test_old_dates_survive(lake):
    root, raw, dl, _ = lake
    # move the odd-date rows out of RAW so they are written
    os.remove(os.path.join(root, "prod", raw, "load_dt=2026-06-21-20-00-41", "part-00000-x-c000.snappy.parquet"))
    write(root, "prod", f"{raw}load_dt=2026-06-21-20-00-41/", rows(range(6, 50)))
    s = vm_raw_remake.main(args(root, raw, dl))
    assert s["written_rows"] == 51
    p = os.path.join(root, "scratch", "vm_backfill_pilot/amnd", f"load_dt={SLICE}")
    t = pq.read_table(p, coerce_int96_timestamp_unit="us").to_pylist()
    got = {r["CONTRACT_NO"]: r["AMND_DATE"] for r in t}
    assert got["P3"] == datetime(1492, 3, 1, 12, 30) and got["P4"] == datetime(1, 1, 1) and got["P5"] is None
    assert {r["CONTRACT_NO"]: r["ORA_ROWSCN"] for r in t}["P3"] == Decimal("1003.0000000000")


def test_refuses_output_in_raw_and_non_empty_scratch(lake):
    root, raw, dl, _ = lake
    bad = args(root, raw, dl)
    bad[bad.index("--out-bucket") + 1] = "prod"
    bad[bad.index("--out-prefix") + 1] = "raw/app/core/amnd/"
    with pytest.raises(SystemExit):
        vm_raw_remake.main(bad)
    vm_raw_remake.main(args(root, raw, dl))
    with pytest.raises(SystemExit):
        vm_raw_remake.main(args(root, raw, dl))               # second run without --replace-scratch
    assert vm_raw_remake.main(args(root, raw, dl, "--replace-scratch"))["written_rows"] == 45


def test_plan_writes_nothing(lake):
    root, raw, dl, _ = lake
    s = vm_raw_remake.main(["plan"] + args(root, raw, dl)[1:])
    assert s["delta_rows"] == 100 and "written_rows" not in s
    assert not os.path.exists(os.path.join(root, "scratch"))


# ------------------------------------------------------------------------------------------------ live mode
def live_args(root, raw, dl, *extra):
    return ["live", "--store", f"local:{root}", "--raw-bucket", "prod", "--raw-folder", raw, "--delta-folder", dl,
            "--slice", SLICE, "--job-name", "DAILY_20:00.RAW_APP_CORE.AMND", "--raw-table-id", "1778",
            "--work-dir", os.path.join(root, "work"), *extra]


def sql_files(root):
    w = os.path.join(root, "work")
    return sorted(os.path.join(w, f) for f in os.listdir(w) if f.endswith("_adw.sql"))


def test_live_without_confirm_writes_nothing(lake):
    root, raw, dl, _ = lake
    s = vm_raw_remake.main(live_args(root, raw, dl))
    assert s["delta_rows"] == 100 and "written_rows" not in s
    assert not os.path.exists(os.path.join(root, "prod", raw, f"load_dt={SLICE}"))
    sql = open(sql_files(root)[-1]).read()
    assert "preflight only" in sql and "EDP_JOB_REGISTRY" in sql and "RUN_STATUS = 'RUNNING'" in sql
    assert "INSERT INTO" not in sql


def test_live_confirm_writes_into_raw_and_emits_audit(lake):
    root, raw, dl, d = lake
    s = vm_raw_remake.main(live_args(root, raw, dl, "--confirm"))
    # whole RAW folder: the 2026-12-01 slice (95..99) now counts, so 50..89 remain
    assert s["written_rows"] == 40 and s["dropped"] == {}
    folder = os.path.join(root, "prod", raw, f"load_dt={SLICE}")
    names = os.listdir(folder)
    assert "_SUCCESS" in names and len([n for n in names if n.endswith(".parquet")]) == 1
    got = sorted(r["CONTRACT_NO"] for r in pq.read_table(folder, coerce_int96_timestamp_unit="us").to_pylist())
    assert got == sorted(f"P{i}" for i in range(50, 90))
    sql = open(sql_files(root)[-1]).read()
    assert "slice WRITTEN" in sql
    assert "'SUCCESS', 100, 40, NULL, NULL);" in sql and "'DAILY_20:00.RAW_APP_CORE.AMND'" in sql
    assert "SYNC_EXTERNAL_PART_TABLE(table_name => 'AMND', schema_name => 'RAW_APP_CORE', update_columns => FALSE)" in sql
    assert f"LOAD_DT = '{SLICE}'" in sql and "expect 40 rows" in sql
    # a second run is refused: the slice now holds data
    with pytest.raises(SystemExit):
        vm_raw_remake.main(live_args(root, raw, dl, "--confirm"))


def test_live_refusals(lake):
    root, raw, dl, _ = lake
    with pytest.raises(SystemExit):   # live never replays a partial folder
        vm_raw_remake.main(live_args(root, raw, dl, "--raw-max-slice", "2026-11-23-10-42-54"))
    write(root, "prod", f"{raw}load_dt={SLICE}/_temporary/0/", rows([1]), success=False)
    with pytest.raises(SystemExit):
        vm_raw_remake.main(live_args(root, raw, dl, "--confirm"))
    assert not any(n.endswith(".parquet") for n in os.listdir(os.path.join(root, "prod", raw, f"load_dt={SLICE}")))


class FakeDb:
    calls = []

    def __init__(self, *a, **k):
        FakeDb.calls = []
        self.role = "PRIMARY"

    def describe(self):
        return ("EXAMPLEDB_EDPPROD", self.role)

    def context(self, job):
        loc = lambda t: {"TABLE_NAME": t, "TABLE_TYPE": "INGESTION", "HOST": "oci://prod@examplens",
                         "PARTITION_NAME": "load_dt"}
        return [dict(loc("AMND"), TABLE_ID=1778, LOCATION="/raw/app/core/amnd/"),
                dict(loc("AMND_DELTA"), TABLE_ID=1780, LOCATION="/raw/app/core/amnd_delta/")]

    def running(self, job):
        return 0

    def start(self, *a):
        FakeDb.calls.append(("start",) + a)

    def end(self, run, et, status, sc, tc, err):
        FakeDb.calls.append(("end", status, sc, tc, err))

    def sync(self, schema, table):
        FakeDb.calls.append(("sync", schema, table))

    def count_slice(self, schema, table, sl):
        return 40

    def close(self, *a):
        pass


def oracle_args(root, raw, dl, *extra):
    pw = os.path.join(root, "pw"); open(pw, "w").write("x")
    return live_args(root, raw, dl, "--db", "oracle", "--adw-dsn", "d", "--adw-user", "u", "--adw-password-file", pw,
                     *extra)


def test_live_oracle_audit_flow(lake, monkeypatch):
    root, raw, dl, _ = lake
    monkeypatch.setattr(vm_raw_remake.adw, "OracleDb", FakeDb)
    s = vm_raw_remake.main(oracle_args(root, raw, dl, "--confirm"))
    kinds = [c[0] for c in FakeDb.calls]
    assert kinds == ["start", "end", "sync"]
    assert FakeDb.calls[0][2:4] == (1778, "DAILY_20:00.RAW_APP_CORE.AMND")
    assert FakeDb.calls[1] == ("end", "SUCCESS", 100, 40, None)
    assert s["ext_table_slice_rows"] == 40


def test_live_oracle_error_and_context_mismatch(lake, monkeypatch):
    root, raw, dl, _ = lake
    monkeypatch.setattr(vm_raw_remake.adw, "OracleDb", FakeDb)

    def boom(*a, **k):
        raise OSError("upload failed")
    monkeypatch.setattr("objstore.LocalStore.put_new", boom)
    with pytest.raises(OSError):
        vm_raw_remake.main(oracle_args(root, raw, dl, "--confirm"))
    assert [c[0] for c in FakeDb.calls] == ["start", "end"] and FakeDb.calls[1][1] == "ERROR"
    assert "upload failed" in FakeDb.calls[1][4]
    with pytest.raises(SystemExit):   # wrong TABLE_ID
        vm_raw_remake.main([x if x != "1778" else "9999" for x in oracle_args(root, raw, dl, "--confirm")])


# ------------------------------------------------------------------------------------------------ LEGACY rebase
def _days(y, m, d):
    import numpy as np
    return int(np.datetime64(f"{y:04d}-{m:02d}-{d:02d}", "D").astype(np.int64))


def test_gregorian_to_julian_days_known_offsets():
    import numpy as np
    f = vm_raw_remake.gregorian_to_julian_days
    # same Y-M-D read in the Julian calendar: Julian minus Gregorian day offset
    cases = [((1, 1, 1), -2), ((23, 7, 28), -2), ((200, 3, 1), 0), ((1492, 3, 1), 9), ((1500, 2, 28), 9),
             ((1500, 3, 10), 10), ((1582, 10, 4), 10), ((1582, 10, 15), 0), ((1600, 1, 1), 0), ((2000, 1, 1), 0)]
    got = f(np.array([_days(*ymd) for ymd, _ in cases]))
    assert [int(g) - _days(*ymd) for g, (ymd, _) in zip(got, cases)] == [o for _, o in cases]


def test_micros_rebase_keeps_time_of_day_and_nulls():
    t = pa.table({"T": pa.array([datetime(1492, 3, 1, 12, 30, 5, 7), None, datetime(2026, 1, 2, 3, 4, 5)],
                                pa.timestamp("us"))})
    r = vm_raw_remake.rebase_table(t, ["T"])["T"].to_pylist()
    assert r[0] == datetime(1492, 3, 10, 12, 30, 5, 7) and r[1] is None and r[2] == datetime(2026, 1, 2, 3, 4, 5)


def test_auto_legacy_rebase_when_newest_raw_slice_is_legacy(lake):
    root, raw, dl, _ = lake
    # the newest RAW slice (as written since 01-12) carries the legacy keys; the old delta does not
    d = os.path.join(root, "prod", raw, "load_dt=2026-12-01-00-30-00")
    for n in os.listdir(d):
        if n.endswith(".parquet"):
            os.remove(os.path.join(d, n))
    t = pa.Table.from_pylist(rows(range(95, 100)), schema=SCHEMA)
    with pq.ParquetWriter(os.path.join(d, "part-00000-x-c000.snappy.parquet"), SCHEMA, compression="snappy",
                          use_deprecated_int96_timestamps=True, store_schema=False) as w:
        w.write_table(t)
        w.add_key_value_metadata({"org.apache.spark.version": "3.5.0", "org.apache.spark.legacyINT96": ""})
    # make the pre-Gregorian row and the year-1 row part of the written set
    os.remove(os.path.join(root, "prod", raw, "load_dt=2026-06-21-20-00-41", "part-00000-x-c000.snappy.parquet"))
    write(root, "prod", f"{raw}load_dt=2026-06-21-20-00-41/", rows(range(6, 50)))
    s = vm_raw_remake.main(live_args(root, raw, dl, "--confirm"))
    assert s["rebase"] == "legacy" and s["pre1582_values"] == {"AMND_DATE": 2}
    folder = os.path.join(root, "prod", raw, f"load_dt={SLICE}")
    part = [n for n in os.listdir(folder) if n.endswith(".parquet")][0]
    pf = pq.ParquetFile(os.path.join(folder, part), coerce_int96_timestamp_unit="us")
    assert pf.metadata.metadata[b"org.apache.spark.legacyINT96"] == b""
    assert pf.schema.column(1).physical_type == "INT96"
    t = pf.read()
    us = dict(zip(t["CONTRACT_NO"].to_pylist(), t["AMND_DATE"].cast(pa.int64()).to_pylist()))
    day = 86_400_000_000
    to_us = lambda dt: int((dt - datetime(1970, 1, 1)).total_seconds()) * 1_000_000 + dt.microsecond
    assert us["P3"] == to_us(datetime(1492, 3, 1, 12, 30)) + 9 * day        # pre-Gregorian value: +9 days
    assert us["P4"] == to_us(datetime(1, 1, 1)) - 2 * day                   # year 1: -2 days
    assert us["P5"] is None and us["P60"] == to_us(datetime(2026, 6, 22, 10, 0))   # after 1582: unchanged


def test_plan_counts_pre1582_and_no_rebase_without_legacy_raw(lake):
    root, raw, dl, _ = lake
    s = vm_raw_remake.main(["plan"] + args(root, raw, dl)[1:] + ["--rebase", "auto"])
    assert s["rebase"] == "none" and s["pre1582_values"] == {"AMND_DATE": 2}


def test_hilo_str_exact():
    a = pa.array([hashlib.md5(b"x").hexdigest(), hashlib.md5(b"x").hexdigest().upper(), "short", "z" * 32])
    hi, lo = vm_raw_remake.hilo_str(a)
    bh, bl = vm_raw_remake.hilo(pa.array([hashlib.md5(b"x").digest()], pa.binary()))
    assert (hi[0], lo[0]) == (bh[0], bl[0])                         # lowercase hex = its bytes
    assert len({(int(h), int(l)) for h, l in zip(hi, lo)}) == 4      # upper case, short and non-hex keyed apart


def test_string_hash_delta(tmp_path):
    """Case: delta hash stored as string; binary RAW slices never match, string RAW slices do (as stored)."""
    root, raw, dl, sl = str(tmp_path), "raw/app/core/project_owner/", "raw/app/core/project_owner_delta/", "2026-09-09-04-13-20"
    ss = pa.schema([("CONTRACT_NO", pa.string()), ("EDP_ROW_HASH", pa.string())])
    srow = lambda ids: [{"CONTRACT_NO": f"P{i}", "EDP_ROW_HASH": hashlib.md5(f"row{i}".encode()).hexdigest()} for i in ids]
    bs = pa.schema([("CONTRACT_NO", pa.string()), ("EDP_ROW_HASH", pa.binary())])
    brow = lambda ids: [{"CONTRACT_NO": f"P{i}", "EDP_ROW_HASH": hashlib.md5(f"row{i}".encode()).digest()} for i in ids]
    write(root, "prod", f"{dl}load_dt={sl}/", srow(range(20)), ss)
    write(root, "prod", f"{raw}load_dt=2026-07-09-04-00-00/", brow(range(0, 10)), bs)     # binary seed: never matches
    write(root, "prod", f"{raw}load_dt=2026-08-17-04-10-18/", srow(range(5, 8)), ss)      # string: matches 5..7
    s = vm_raw_remake.main(["pilot", "--store", f"local:{root}", "--raw-bucket", "prod", "--raw-folder", raw,
                            "--delta-folder", dl, "--slice", sl, "--out-bucket", "scratch", "--out-prefix", "o/",
                            "--work-dir", os.path.join(root, "work")])
    assert s["written_rows"] == 17
    assert s["string_hash_slices"] == ["2026-07-09-04-00-00"]


# ------------------------------------------------------------------------------------------------ vm_extract.py
import json  # noqa: E402
import vm_extract  # noqa: E402


def test_extract_matches_spark_delta(tmp_path):
    """Source rows -> delta slice like Spark 2.x: same hash, layout copied from the template, RAW parity via pilot."""
    root = str(tmp_path)
    dl, raw = "raw/app/core/tab_x_delta/", "raw/app/core/tab_x/"
    tschema = pa.schema([("ID", pa.string()), ("NAME", pa.string()), ("UPD", pa.timestamp("us")),
                         ("ORA_ROWSCN", pa.decimal128(38, 10)), ("EDP_ROW_HASH", pa.string()),
                         ("EDP_ETL_JOB_NAME", pa.string()), ("EDP_ETL_JOB_TIME", pa.string())])
    src = [["1", "a", "2026-09-01 10:00:00", 111], ["2", None, "0001-01-01 00:00:00", 112],
           ["3", "ç", "2026-09-02 10:00:00.5", 113]]

    def spark_hash(r):                                    # what Spark 2.x stored
        return hashlib.md5("".join(["" if v is None else v for v in r[:3]]).encode()).hexdigest()
    rows_ = [{"ID": r[0], "NAME": r[1], "UPD": datetime.fromisoformat(r[2]), "ORA_ROWSCN": Decimal(r[3]),
              "EDP_ROW_HASH": spark_hash(r), "EDP_ETL_JOB_NAME": "app", "EDP_ETL_JOB_TIME": "x"}
             for r in src]
    rows_[1]["EDP_ROW_HASH"] = hashlib.md5(b"20001-01-01 00:00:00").hexdigest()
    rows_[2]["EDP_ROW_HASH"] = hashlib.md5("3ç2026-09-02 10:00:00.5".encode()).hexdigest()
    write(root, "prod", f"{dl}load_dt=2026-09-01-04-00-00/", rows_[:1], tschema)          # template (Spark delta)
    write(root, "prod", f"{raw}load_dt=2026-09-01-04-00-00/", rows_[:2], tschema)         # RAW has rows 1 and 2
    spec = tmp_path / "spec.json"
    spec.write_text(json.dumps({"owner": "CORE", "table": "TAB_X",
                                "cols": [["ID", "NUMBER"], ["NAME", "VARCHAR2"], ["UPD", "DATE"], ["BLOBBY", "BLOB"]]}))
    srcf = tmp_path / "src.json"
    srcf.write_text(json.dumps({"cols": ["ID", "NAME", "UPD", "ORA_ROWSCN"], "timestamp_cols": ["UPD"],
                                "rows": [[r[0], r[1], r[2].replace(" ", "T"), r[3]] for r in src]}))
    s = vm_extract.main(["extract", "--spec", str(spec), "--store", f"local:{root}", "--source", f"json:{srcf}",
                         "--delta-folder", dl, "--slice", "2026-12-06-12-00-00", "--out-bucket", "scratch",
                         "--out-prefix", "vm_extract/tab_x/", "--work-dir", os.path.join(root, "work")])
    assert s["rows"] == 3 and s["md5_cols"] == 3
    assert "CAST(ID AS VARCHAR2(2000)) ID" in s["sql"] and "CAST(UPD AS TIMESTAMP) UPD" in s["sql"]
    d = os.path.join(root, "scratch", "vm_extract/tab_x", "load_dt=2026-12-06-12-00-00")
    pf = pq.ParquetFile(os.path.join(d, [n for n in os.listdir(d) if n.endswith(".parquet")][0]),
                        coerce_int96_timestamp_unit="us")
    got = pf.read().to_pylist()
    assert [r["EDP_ROW_HASH"] for r in got] == [r["EDP_ROW_HASH"] for r in rows_]
    assert pf.schema.column(2).physical_type == "INT96" and all(f.nullable for f in pf.schema_arrow)
    assert b"ARROW:schema" not in pf.metadata.metadata
    # RAW parity: the pilot on the scratch delta keeps only row 3 (rows 1 and 2 are in RAW with the same hash)
    p = vm_raw_remake.main(["pilot", "--store", f"local:{root}", "--raw-bucket", "prod", "--raw-folder", raw,
                            "--delta-folder", "vm_extract/tab_x/", "--delta-bucket", "scratch",
                            "--slice", "2026-12-06-12-00-00", "--out-bucket", "scratch", "--out-prefix", "o/",
                            "--work-dir", os.path.join(root, "work")])
    assert p["written_rows"] == 1


def test_extract_refuses_renamed_column(tmp_path):
    root = str(tmp_path)
    dl = "raw/app/core/tab_y_delta/"
    write(root, "prod", f"{dl}load_dt=2026-09-01-04-00-00/", [{"ID": "1", "OTHER": "x", "EDP_ROW_HASH": "h"}],
          pa.schema([("ID", pa.string()), ("OTHER", pa.string()), ("EDP_ROW_HASH", pa.string())]))
    spec = tmp_path / "spec.json"
    spec.write_text(json.dumps({"owner": "CORE", "table": "TAB_Y", "cols": [["ID", "NUMBER"], ["NAME", "VARCHAR2"]]}))
    with pytest.raises(SystemExit):
        vm_extract.main(["extract", "--spec", str(spec), "--store", f"local:{root}", "--source", "json:/dev/null",
                         "--delta-folder", dl, "--out-prefix", "x/", "--out-bucket", "scratch",
                         "--work-dir", os.path.join(root, "work")])


def test_extract_and_remake_keep_spark_integer_decimals(tmp_path):
    """Spark stores decimal(p<=18) as INT32/INT64 (CORE.CASE_DELTA, 17-12): extract and remake must write the same."""
    root = str(tmp_path)
    dl, raw = "raw/app/core/case_x_delta/", "raw/app/core/case_x/"
    tschema = pa.schema([("CONTRACT_NO", pa.decimal128(9, 0)), ("EST_AMT", pa.decimal128(14, 2)),
                         ("BIG", pa.decimal128(38, 10)), ("ORA_ROWSCN", pa.decimal128(38, 10)),
                         ("EDP_ROW_HASH", pa.string()), ("EDP_ETL_JOB_NAME", pa.string()),
                         ("EDP_ETL_JOB_TIME", pa.string())])
    src = [[100789, "150000.00", "1.5", 11], [100789, "0.00", None, 12]]

    def spark_hash(r):
        return hashlib.md5("".join("" if v is None else v for v in r).encode()).hexdigest()
    tpl = {"CONTRACT_NO": Decimal(1), "EST_AMT": Decimal("1.00"), "BIG": None, "ORA_ROWSCN": Decimal(1),
           "EDP_ROW_HASH": "x", "EDP_ETL_JOB_NAME": "app", "EDP_ETL_JOB_TIME": "x"}
    write(root, "prod", f"{dl}load_dt=2026-12-17-00-00-02/", [tpl], tschema, dec_int=True)
    write(root, "prod", f"{raw}load_dt=2026-12-17-00-00-02/", [tpl], tschema, dec_int=True)
    phys_tpl = {c: pq.ParquetFile(os.path.join(root, "prod", dl, "load_dt=2026-12-17-00-00-02",
                                               "part-00000-x-c000.snappy.parquet")).schema.column(i).physical_type
                for i, c in enumerate(tschema.names)}
    assert phys_tpl["CONTRACT_NO"] == "INT32" and phys_tpl["EST_AMT"] == "INT64" and phys_tpl["BIG"] == "FIXED_LEN_BYTE_ARRAY"
    spec = tmp_path / "spec.json"
    spec.write_text(json.dumps({"owner": "CORE", "table": "CASE_X",
                                "cols": [["CONTRACT_NO", "NUMBER"], ["EST_AMT", "NUMBER"], ["BIG", "NUMBER"]]}))
    srcf = tmp_path / "src.json"
    srcf.write_text(json.dumps({"cols": ["CONTRACT_NO", "EST_AMT", "BIG", "ORA_ROWSCN"], "rows": src,
                                "decimal_cols": ["CONTRACT_NO", "EST_AMT", "BIG", "ORA_ROWSCN"]}))
    s = vm_extract.main(["extract", "--spec", str(spec), "--store", f"local:{root}", "--source", f"json:{srcf}",
                         "--delta-folder", dl, "--slice", "2026-12-17-15-00-00", "--out-bucket", "scratch",
                         "--out-prefix", "vm_extract/case_x/", "--work-dir", os.path.join(root, "work")])
    assert s["rows"] == 2
    d = os.path.join(root, "scratch", "vm_extract/case_x", "load_dt=2026-12-17-15-00-00")
    pf = pq.ParquetFile(os.path.join(d, [n for n in os.listdir(d) if n.endswith(".parquet")][0]))
    assert {c: pf.schema.column(pf.schema_arrow.get_field_index(c)).physical_type for c in tschema.names} == phys_tpl
    got = pf.read().to_pylist()
    assert [r["EST_AMT"] for r in got] == [Decimal("150000.00"), Decimal("0.00")]
    assert [r["EDP_ROW_HASH"] for r in got] == [spark_hash(["100789", "150000.00", "1.5000000000"]),
                                                spark_hash(["100789", "0.00", None])]
    p = vm_raw_remake.main(["pilot", "--store", f"local:{root}", "--raw-bucket", "prod", "--raw-folder", raw,
                            "--delta-folder", "vm_extract/case_x/", "--delta-bucket", "scratch",
                            "--slice", "2026-12-17-15-00-00", "--out-bucket", "scratch", "--out-prefix", "o/",
                            "--work-dir", os.path.join(root, "work")])
    assert p["written_rows"] == 2
    o = os.path.join(root, "scratch", "o", "load_dt=2026-12-17-15-00-00")
    po = pq.ParquetFile(os.path.join(o, [n for n in os.listdir(o) if n.endswith(".parquet")][0]))
    assert {c: po.schema.column(po.schema_arrow.get_field_index(c)).physical_type for c in tschema.names} == phys_tpl


# ------------------------------------------------------------------------------------------------ vm_reload.py
import vm_reload  # noqa: E402


def ctx(tid, proj, schema, table, ttype, host, loc, fmt="parquet"):
    return {"TABLE_ID": tid, "PROJECT_ID": proj, "SCHEMA_NAME": schema, "TABLE_NAME": table, "TABLE_TYPE": ttype,
            "HOST": host, "LOCATION": loc, "FORMAT": fmt, "PARTITION_NAME": "load_dt"}


CTX_ROWS = [ctx(5916, "DAILY_04_C", "CORE", "TAB_Z", None, "SRCHOST:1521", "core-standby.acme.example", vm_reload.ORACLE),
            ctx(5917, "DAILY_04_C", "RAW_APP_CORE", "TAB_Z", "INGESTION", "oci://prod@ns", "/raw/app/core/tab_z/"),
            ctx(5919, "DAILY_04_C", "RAW_APP_CORE", "TAB_Z_DELTA", "INGESTION", "oci://prod@ns",
                "/raw/app/core/tab_z_delta/"),
            ctx(5918, "DAILY_04_C", "INTEG_APP_CORE", "TAB_Z", "INTEGRATION", "x", "/curated/app/core/tab_z/")]


def test_reload_resolve():
    t = vm_reload.resolve(CTX_ROWS, "tab_z")
    assert t == {"name": "tab_z", "table": "TAB_Z", "job": "DAILY_04_C.RAW_APP_CORE.TAB_Z", "raw_table_id": 5917,
                 "bucket": "prod", "raw_folder": "raw/app/core/tab_z/", "delta_folder": "raw/app/core/tab_z_delta/",
                 "source_table_id": 5916, "source_location": "core-standby.acme.example"}
    two = CTX_ROWS + [ctx(9, "DAILY_00", "RAW_APP_CORE", "TAB_Z", "INGESTION", "oci://prod@ns", "/raw/app/core/tab_z/")]
    with pytest.raises(vm_raw_remake.Refused):
        vm_reload.resolve(two, "TAB_Z")                                   # ambiguous: two projects
    assert vm_reload.resolve(two, "DAILY_04_C.RAW_APP_CORE.TAB_Z")["raw_table_id"] == 5917
    assert vm_reload.resolve(two, "CORE.TAB_Z")["raw_table_id"] == 5917          # source schema picks the project
    with pytest.raises(vm_raw_remake.Refused):
        vm_reload.resolve(CTX_ROWS, "SRCF.TAB_Z")


class CtxDb:
    """ADW stand-in: context rows for vm_reload, DDL rows for vm_extract spec (spec is patched in the test)."""
    def __init__(self, rows):
        self.c = self
        self.rows = rows

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *x):
        return False

    def execute(self, sql, **kw):
        self.description = [(k,) for k in self.rows[0]]

    def fetchall(self):
        return [tuple(r.values()) for r in self.rows]


def test_reload_scratch_end_to_end(tmp_path, monkeypatch):
    root = str(tmp_path)
    dl, raw = "raw/app/core/tab_z_delta/", "raw/app/core/tab_z/"
    ts = pa.schema([("ID", pa.string()), ("EDP_ROW_HASH", pa.string()), ("EDP_ETL_JOB_NAME", pa.string()),
                    ("EDP_ETL_JOB_TIME", pa.string())])
    h = lambda i: hashlib.md5(str(i).encode()).hexdigest()  # noqa: E731
    write(root, "prod", f"{dl}load_dt=2026-09-01-04-00-00/",
          [{"ID": "1", "EDP_ROW_HASH": h(1), "EDP_ETL_JOB_NAME": "a", "EDP_ETL_JOB_TIME": "b"}], ts)
    write(root, "prod", f"{raw}load_dt=2026-09-01-04-00-00/",
          [{"ID": str(i), "EDP_ROW_HASH": h(i), "EDP_ETL_JOB_NAME": "a", "EDP_ETL_JOB_TIME": "b"}
           for i in (1, 2)], ts)
    rows = tmp_path / "rows.json"
    rows.write_text(json.dumps({"cols": ["ID"], "rows": [["1"], ["2"], ["3"]]}))
    cfg = {"adw": {"dsn": "x", "user": "u", "password_file": "p"}, "scratch_bucket": "scratch",
           "scratch_prefix": "vm_reload/", "work_dir": os.path.join(root, "work"), "run_dir": root,
           "source_runner": {"prefix": ["bash", "-c"], "python": sys.executable, "shell_template": "{python} {args}"},
           "sources": {"core-standby.acme.example": {"login": "json_rows", "path": str(rows)}}}
    (tmp_path / "cfg.json").write_text(json.dumps(cfg))

    def fake_run(cmd, log_path):          # spec needs ADW: write it directly; everything else really runs
        if "spec" in cmd and "vm_extract.py" in cmd[2]:
            spec = cmd[cmd.index("--spec") + 1]
            json.dump({"owner": "CORE", "table": "TAB_Z", "cols": [["ID", "NUMBER"]]}, open(spec, "w"))
            return 0, {}, ""
        return real_run(cmd, log_path)
    real_run = vm_reload.run
    monkeypatch.setattr(vm_reload, "run", fake_run)
    s = vm_reload.main(["TAB_Z", "--where", "ID > 0", "--config", str(tmp_path / "cfg.json"),
                        "--store", f"local:{root}", "--slice", "2026-12-06-15-00-00"], db=CtxDb(CTX_ROWS))
    assert s == [{"table": "TAB_Z", "job": "DAILY_04_C.RAW_APP_CORE.TAB_Z", "source_rows": 3,
                  "delta": "scratch/vm_reload/tab_z/load_dt=2026-12-06-15-00-00/" + s[0]["delta"].split("/")[-1],
                  "new_vs_raw": 1, "raw": s[0]["raw"], "status": "OK"}]
    assert not os.path.exists(os.path.join(root, "prod", dl, "load_dt=2026-12-06-15-00-00"))   # nothing in raw/


def test_extract_plan_oracle_hash():
    """Ingestion 1.0.0 (binary EDP_ROW_HASH): the hash is selected from Oracle like IngestionJob 1.0.0 builds it."""
    spec = {"owner": "SRCF", "table": "T", "cols": [["ID", "NUMBER"], ["DESC", "VARCHAR2"], ["DOC", "CLOB"],
                                                      ["D", "DATE"]]}
    fields = [pa.field("ID", pa.string()), pa.field("DESC", pa.string()), pa.field("DOC", pa.string()),
              pa.field("D", pa.timestamp("us")), pa.field("ORA_ROWSCN", pa.decimal128(38, 10)),
              pa.field("EDP_ROW_HASH", pa.binary()), pa.field("EDP_ETL_JOB_NAME", pa.string()),
              pa.field("EDP_ETL_JOB_TIME", pa.string())]
    p = vm_extract.build_plan(spec, {"schema": pa.schema(fields)}, "D >= DATE '2026-12-02'")
    assert p["oracle_hash"] and p["src"] == ["ID", "DESC", "DOC", "D", "ORA_ROWSCN", "EDP_ROW_HASH"]
    assert p["sql"] == ("SELECT CAST(ID AS VARCHAR2(2000)) ID, \"DESC\", DOC, CAST(D AS TIMESTAMP) D, ORA_ROWSCN, "
                        "STANDARD_HASH( STANDARD_HASH(ID, 'MD5') || STANDARD_HASH(\"DESC\", 'MD5') || "
                        "STANDARD_HASH(D, 'MD5'), 'MD5') EDP_ROW_HASH FROM SRCF.T WHERE D >= DATE '2026-12-02'")
    fields[5] = pa.field("EDP_ROW_HASH", pa.string())
    p = vm_extract.build_plan(spec, {"schema": pa.schema(fields)})
    assert not p["oracle_hash"] and "STANDARD_HASH" not in p["sql"] and "EDP_ROW_HASH" not in p["src"]


def test_dbident_tags_session(monkeypatch):
    import dbident

    class Conn:
        pass

    monkeypatch.setattr(sys, "argv", ["/var/lib/ocarun/vmbf/vm_backfill/vm_reload.py"])
    c = dbident.tag(Conn())
    assert (c.client_identifier, c.module, c.action) == ("edp_tools", "edp_tools", "vm_reload")
    assert dbident.tag(Conn(), "vm_extract").action == "vm_extract"
    monkeypatch.setattr(sys, "argv", ["-"])
    assert dbident.tag(Conn()).action == "edp_tools"
    assert dbident.logon_params() == {"program": "edp_tools", "osuser": "edp_tools", "driver_name": "edp_tools"}


# ------------------------------------------------------------------------------------- SQL Server sources (2.0.1)
import uuid  # noqa: E402

MSSQL_TPL = pa.schema([("ItemID", pa.int32()), ("GroupName", pa.string()), ("Deleted", pa.string()),
                       ("Flag", pa.int32()), ("Stamp", pa.string()), ("RowGuid", pa.string()),
                       ("Amount", pa.decimal128(19, 4)), ("DateTimeStamp", pa.timestamp("us")),
                       pa.field("EDP_ETL_JOB_NAME", pa.string(), nullable=False),
                       pa.field("EDP_ETL_JOB_TIME", pa.string(), nullable=False)])
MSSQL_SPEC = {"owner": "dbo", "table": "Item_Groups", "format": vm_extract.MSSQL,
              "host": "CALLCENTER-DB.ACME.EXAMPLE:1433", "location": "callcenter_db",
              "cols": [["ItemID", "NUMBER", 10], ["GroupName", "VARCHAR2", None],
                       ["Deleted", "CHAR", None], ["Flag", "NUMBER", 3], ["Stamp", "RAW", None],
                       ["RowGuid", "VARCHAR2", None], ["Amount", "NUMBER", 19], ["DateTimeStamp", "TIMESTAMP", None]]}


def test_mssql_plan_matches_ingestion_2_0_1():
    p = vm_extract.build_plan(MSSQL_SPEC, {"schema": MSSQL_TPL}, "DateTimeStamp >= '2026-12-12'")
    assert p["sql"] == ("SELECT [ItemID] AS [ItemID], [GroupName] AS [GroupName], "
                        "[Deleted] AS [Deleted], CAST([Flag] AS INT) AS [Flag], "
                        "CONVERT(NVARCHAR(MAX),CAST([Stamp] AS VARBINARY(MAX)),1) AS [Stamp], [RowGuid] AS [RowGuid], "
                        "[Amount] AS [Amount], [DateTimeStamp] AS [DateTimeStamp] FROM [dbo].[Item_Groups] "
                        "WHERE DateTimeStamp >= '2026-12-12'")
    assert not p["spark_hash"] and not p["oracle_hash"] and p["md5_cols"] == []
    with pytest.raises(vm_raw_remake.Refused):                       # 2.0.1 never hashes SQL Server rows
        vm_extract.build_plan(MSSQL_SPEC, {"schema": MSSQL_TPL.append(pa.field("EDP_ROW_HASH", pa.string()))})
    with pytest.raises(vm_raw_remake.Refused):                       # exclude config: DDL column missing in the template
        vm_extract.build_plan(MSSQL_SPEC, {"schema": MSSQL_TPL.remove(1)})


def test_mssql_values_like_jdbc():
    g = uuid.UUID("0f8fad5b-d9cb-469f-a165-70867728950e")
    assert vm_extract.spark_str(g) == "0F8FAD5B-D9CB-469F-A165-70867728950E"
    assert vm_extract.conv(g, pa.string()) == "0F8FAD5B-D9CB-469F-A165-70867728950E"
    assert vm_extract.conv(Decimal("7"), pa.int32()) == 7 and vm_extract.conv(True, pa.int32()) == 1


def test_mssql_extract_direct_into_raw(tmp_path):
    """No _DELTA: the slice goes straight into the RAW folder, layout of the newest RAW slice, no hash column."""
    root = str(tmp_path)
    raw = "raw/app/dbo/item_groups/"
    old = {"ItemID": 1, "GroupName": "a", "Deleted": "N", "Flag": 1, "Stamp": "0x01", "RowGuid": "G",
           "Amount": Decimal("1.5000"), "DateTimeStamp": datetime(2026, 10, 25, 5, 0),
           "EDP_ETL_JOB_NAME": "app", "EDP_ETL_JOB_TIME": "2026-10-25 05:17:12"}
    write(root, "prod", f"{raw}load_dt=2026-10-25-05-17-12/", [old], MSSQL_TPL)
    spec = tmp_path / "spec.json"
    spec.write_text(json.dumps(MSSQL_SPEC))
    srcf = tmp_path / "src.json"
    srcf.write_text(json.dumps({"cols": [c[0] for c in MSSQL_SPEC["cols"]], "timestamp_cols": ["DateTimeStamp"],
                                "decimal_cols": ["Amount"],
                                "rows": [[1, "a", "N", 1, "0x01", "G", "1.5", "2026-12-12T08:00:00.123"],
                                         [2, None, "Y", 0, None, None, None, None]]}))
    common = ["extract", "--spec", str(spec), "--store", f"local:{root}", "--source", f"json:{srcf}",
              "--delta-folder", raw, "--slice", "2026-12-16-17-00-00", "--work-dir", os.path.join(root, "work")]
    with pytest.raises(SystemExit):                       # a RAW folder needs --direct
        vm_extract.main(common + ["--live", "--confirm"])
    s = vm_extract.main(common + ["--direct", "--live", "--confirm"])
    assert s["rows"] == 2 and s["target"] == "raw (direct)"
    d = os.path.join(root, "prod", raw, "load_dt=2026-12-16-17-00-00")
    pf = pq.ParquetFile(os.path.join(d, [n for n in os.listdir(d) if n.endswith(".parquet")][0]),
                        coerce_int96_timestamp_unit="us")
    got = pf.read().to_pylist()
    assert pf.schema_arrow.names == MSSQL_TPL.names and os.path.exists(os.path.join(d, "_SUCCESS"))
    assert got[0]["DateTimeStamp"] == datetime(2026, 12, 12, 8, 0, 0, 123000) and got[0]["Amount"] == Decimal("1.5000")
    assert got[1]["GroupName"] is None and got[1]["Flag"] == 0
    assert pf.schema.column(7).physical_type == "INT96"
    assert pf.schema_arrow == MSSQL_TPL.remove_metadata()      # ETL columns REQUIRED like Spark's, the rest OPTIONAL
    with pytest.raises(SystemExit):                       # never overwrites an existing slice
        vm_extract.main(common + ["--direct", "--live", "--confirm"])


class FakeTds:
    """python-tds stand-in: records connect() and the statements."""
    def __init__(self, db="callcenter_db"):
        self.db, self.kw, self.sql = db, None, []

    def connect(self, **kw):
        self.kw = kw
        return self

    def cursor(self):
        return self

    def execute(self, sql):
        self.sql.append(sql)
        self.description = [("DB",)] if sql == "SELECT DB_NAME()" else [("A",), ("B",)]
        self._rows = [(self.db,)] if sql == "SELECT DB_NAME()" else [(1, "x"), (2, "y")]

    def fetchone(self):
        return self._rows[0]

    def fetchmany(self, n):
        r, self._rows = self._rows, []
        return r

    def close(self):
        self.closed = True


def test_mssql_fetch_login_and_guards(tmp_path, monkeypatch):
    env = tmp_path / "callcenter_db.env"
    env.write_text("# CALLCENTER_DB\nCC_USER=edpuser\nexport CC_PASSWORD='p=w'\n")
    fake = FakeTds()
    monkeypatch.setitem(sys.modules, "pytds", fake)
    cfg = {"login": "mssql_env", "env_file": str(env), "env_prefix": "CC_", "expect_db": "callcenter_db"}
    it = vm_extract.mssql_fetch(cfg, "SELECT [A] AS [A] FROM [dbo].[T]", MSSQL_SPEC)
    assert next(it) == ["A", "B"] and next(it) == [[1, "x"], [2, "y"]]
    assert list(it) == [] and fake.closed
    assert fake.kw["server"] == "CALLCENTER-DB.ACME.EXAMPLE" and fake.kw["port"] == 1433
    assert fake.kw["database"] == "callcenter_db" and fake.kw["password"] == "p=w"
    assert fake.kw["readonly"] is True and fake.kw["appname"] == "edp_tools"
    assert vm_extract.read_env(str(env)) == {"CC_USER": "edpuser", "CC_PASSWORD": "p=w"}
    with pytest.raises(vm_raw_remake.Refused):
        next(vm_extract.mssql_fetch(cfg, "DELETE FROM [dbo].[T]", MSSQL_SPEC))
    with pytest.raises(vm_raw_remake.Refused):
        next(vm_extract.mssql_fetch(cfg, "SELECT 1; DROP TABLE x", MSSQL_SPEC))
    monkeypatch.setitem(sys.modules, "pytds", FakeTds(db="master"))
    with pytest.raises(vm_raw_remake.Refused):                       # wrong database
        next(vm_extract.mssql_fetch(cfg, "SELECT [A] AS [A] FROM [dbo].[T]", MSSQL_SPEC))


MSSQL_CTX = [ctx(6688, "DAILY_04_C", "dbo", "Item_Groups", None, "CALLCENTER-DB.ACME.EXAMPLE:1433", "callcenter_db",
                 vm_reload.MSSQL),
             ctx(6689, "DAILY_04_C", "RAW_APP_DBO", "Item_Groups", "INGESTION", "oci://prod@ns",
                 "/raw/app/dbo/item_groups/"),
             ctx(6690, "DAILY_04_C", "INTEG_APP_DBO", "Item_Groups", "CURATION", "oci://prod@ns",
                 "/curated/app/dbo/item_groups/")]


def test_reload_resolve_mssql_direct():
    for name in ("RAW_APP_DBO.ITEM_GROUPS", "dbo.Item_Groups", "DAILY_04_C.RAW_APP_DBO.Item_Groups"):
        t = vm_reload.resolve(MSSQL_CTX, name)
        assert t["direct"] and t["delta_folder"] is None and t["raw_schema"] == "RAW_APP_DBO"
        assert (t["raw_table_id"], t["source_table_id"], t["source_location"]) == (6689, 6688, "callcenter_db")
        assert t["job"] == "DAILY_04_C.RAW_APP_DBO.Item_Groups" and t["table"] == "ITEM_GROUPS"
    no_delta_oracle = [r for r in CTX_ROWS if r["TABLE_NAME"] != "TAB_Z_DELTA"]
    with pytest.raises(vm_raw_remake.Refused):            # Oracle sources still need their _DELTA row
        vm_reload.resolve(no_delta_oracle, "TAB_Z")


class DirectDb(CtxDb):
    def __init__(self, rows, slice_rows=2):
        super().__init__(rows)
        self.calls, self.slice_rows = [], slice_rows

    def running(self, job):
        return 0

    def start(self, run, tid, job, st):
        self.calls.append(("start", tid, job))

    def end(self, run, et, status, sc, tc, err):
        self.calls.append(("end", status, sc, tc, err))

    def sync(self, schema, table):
        self.calls.append(("sync", schema, table))

    def count_slice(self, schema, table, sl):
        return self.slice_rows


def _direct_setup(tmp_path, monkeypatch, src_rows):
    root = str(tmp_path)
    raw = "raw/app/dbo/item_groups/"
    ts = pa.schema([("ItemID", pa.int32()), ("EDP_ETL_JOB_NAME", pa.string()),
                    ("EDP_ETL_JOB_TIME", pa.string())])
    write(root, "prod", f"{raw}load_dt=2026-10-25-05-17-12/",
          [{"ItemID": 1, "EDP_ETL_JOB_NAME": "a", "EDP_ETL_JOB_TIME": "b"}], ts)
    rows = tmp_path / "rows.json"
    rows.write_text(json.dumps({"cols": ["ItemID"], "rows": src_rows}))
    cfg = {"adw": {"dsn": "x", "user": "u", "password_file": "p"}, "scratch_bucket": "scratch",
           "scratch_prefix": "vm_reload/", "work_dir": os.path.join(root, "work"), "run_dir": root,
           "source_runner": {"prefix": ["bash", "-c"], "python": sys.executable, "shell_template": "{python} {args}"},
           "sources": {"callcenter_db": {"login": "json_rows", "path": str(rows)}}}
    (tmp_path / "cfg.json").write_text(json.dumps(cfg))
    real_run = vm_reload.run

    def fake_run(cmd, log_path):
        if "spec" in cmd and "vm_extract.py" in cmd[2]:
            spec = cmd[cmd.index("--spec") + 1]
            json.dump({**MSSQL_SPEC, "cols": [["ItemID", "NUMBER", 10]]}, open(spec, "w"))
            return 0, {}, ""
        return real_run(cmd, log_path)
    monkeypatch.setattr(vm_reload, "run", fake_run)
    return root, raw, ["RAW_APP_DBO.ITEM_GROUPS", "--where", "1=1", "--config", str(tmp_path / "cfg.json"),
                       "--store", f"local:{root}", "--slice", "2026-12-16-17-00-00"]


def test_reload_mssql_scratch_and_live(tmp_path, monkeypatch):
    root, raw, argv = _direct_setup(tmp_path, monkeypatch, [[1], [2]])
    s = vm_reload.main(argv, db=DirectDb(MSSQL_CTX))
    assert s[0]["status"] == "OK" and s[0]["source_rows"] == 2
    assert s[0]["raw"].startswith("scratch/vm_reload/item_groups/load_dt=2026-12-16-17-00-00/")
    assert not os.path.exists(os.path.join(root, "prod", raw, "load_dt=2026-12-16-17-00-00"))
    s = vm_reload.main(argv + ["--live", "--no-raw", "--confirm"], db=DirectDb(MSSQL_CTX))
    assert s[0]["status"] == "REFUSED"
    db = DirectDb(MSSQL_CTX)
    s = vm_reload.main(argv + ["--live", "--confirm"], db=db)
    assert s[0]["status"] == "OK" and s[0]["new_vs_raw"] == 2 and s[0]["ext_table_slice_rows"] == 2
    assert [c[0] for c in db.calls] == ["start", "end", "sync"]
    assert db.calls[0] == ("start", 6689, "DAILY_04_C.RAW_APP_DBO.Item_Groups")
    assert db.calls[1] == ("end", "SUCCESS", 2, 2, None)
    assert db.calls[2] == ("sync", "RAW_APP_DBO", "ITEM_GROUPS")
    assert os.path.exists(os.path.join(root, "prod", raw, "load_dt=2026-12-16-17-00-00", "_SUCCESS"))
    db = DirectDb(MSSQL_CTX)                               # same slice again: refused by the extract, audit ERROR
    s = vm_reload.main(argv + ["--live", "--confirm"], db=db)
    assert s[0]["status"] == "FAILED extract" and db.calls[1][:2] == ("end", "ERROR")
    assert [c[0] for c in db.calls] == ["start", "end"]
