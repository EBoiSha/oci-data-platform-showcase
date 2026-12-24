"""Parquet date/timestamp writes with the run settings of scripts/run_conf.py on a REAL Spark 3.5.0.

The ADW external tables read the parquet files in the hybrid Julian/Gregorian calendar: a day count before 1582-10-15
is a Julian date. Spark 3.5 counts days in the proleptic Gregorian calendar. NIGHTLY_PARITY_CONF writes *InWrite =
LEGACY, so Spark rebases the values before 1582-10-15 to their Julian day count and marks the file
(org.apache.spark.legacyDateTime / legacyINT96); every value from 1582-10-15 on is written unchanged. The raw values are
checked with pyarrow, which does no rebasing (the same day count ADW reads). Data Flow runs in UTC; the test sets the
JVM default and session time zones to UTC, because the INT96 legacy rebase uses the JVM default time zone.

Run with the same interpreter as test_real_spark35.py. Spark on Windows writes files only with Hadoop's winutils.exe
(HADOOP_HOME); without it the write tests are skipped.
"""
import datetime as dt
import os
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "scripts"))
import run_conf  # noqa: E402

pyspark = pytest.importorskip("pyspark")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
from pyspark.sql import SparkSession  # noqa: E402

REBASE_KEYS = [k for k in run_conf.NIGHTLY_PARITY_CONF if k.startswith("spark.sql.parquet.")]
VALUES = ["0001-01-01 00:00:00", "0023-07-28 00:00:00", "1492-09-24 00:00:00", "1582-10-14 00:00:00",
          "1582-10-15 00:00:00", "1900-01-01 12:34:56", "2026-12-02 08:00:00.123456"]
CUTOVER = dt.date(1582, 10, 15)          # first Gregorian day of the hybrid calendar
GAP_START = dt.date(1582, 10, 5)         # 1582-10-05 .. 1582-10-14 do not exist in the hybrid calendar
EPOCH_JDN = 2440588                      # Julian Day Number of 1970-01-01

needs_winutils = pytest.mark.skipif(
    os.name == "nt" and not pathlib.Path(os.environ.get("HADOOP_HOME", "-"), "bin", "winutils.exe").exists(),
    reason="Spark on Windows needs HADOOP_HOME\\bin\\winutils.exe to write files")


def julian_days(day):
    """Day count from 1970-01-01 of the JULIAN calendar date with the same year/month/day (what ADW reads)."""
    a = (14 - day.month) // 12
    y, m = day.year + 4800 - a, day.month + 12 * a - 3
    return day.day + (153 * m + 2) // 5 + 365 * y + y // 4 - 32083 - EPOCH_JDN


def proleptic_days(day):
    return (day - dt.date(1970, 1, 1)).days


def stamp(text):
    return dt.datetime.fromisoformat(text)


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config(
        "spark.driver.extraJavaOptions", "-Duser.timezone=UTC").getOrCreate()
    jtz = session.sparkContext._jvm.java.util.TimeZone
    jvm_zone = jtz.getDefault()
    jtz.setDefault(jtz.getTimeZone("UTC"))            # the JVM may come from an earlier test module
    saved = {k: session.conf.get(k, None) for k in REBASE_KEYS + ["spark.sql.session.timeZone"]}
    session.conf.set("spark.sql.session.timeZone", "UTC")
    yield session
    for k, v in saved.items():
        session.conf.unset(k) if v is None else session.conf.set(k, v)
    jtz.setDefault(jvm_zone)


def write(spark, path, modes):
    for k in REBASE_KEYS:
        spark.conf.set(k, modes[k])
    rows = ", ".join(f"({i}, TIMESTAMP'{v}')" for i, v in enumerate(VALUES))
    spark.sql(f"SELECT id, CAST(ts AS DATE) AS d, ts FROM VALUES {rows} AS t(id, ts)").coalesce(1).write.parquet(str(path))
    files = sorted(path.glob("part-*.parquet"))
    assert len(files) == 1, files
    return files[0]


def raw(file):
    """Values as stored: date32 day counts and INT96 as epoch milliseconds (ns would wrap before 1677)."""
    table = pq.read_table(file, coerce_int96_timestamp_unit="ms").sort_by("id")
    return (table.column("d").cast(pa.int32()).to_pylist(),
            table.column("ts").cast(pa.int64()).to_pylist())


def test_parity_conf_writes_legacy():
    assert {k: run_conf.NIGHTLY_PARITY_CONF[k] for k in REBASE_KEYS} == {
        "spark.sql.parquet.int96RebaseModeInRead": "CORRECTED", "spark.sql.parquet.int96RebaseModeInWrite": "LEGACY",
        "spark.sql.parquet.datetimeRebaseModeInRead": "CORRECTED", "spark.sql.parquet.datetimeRebaseModeInWrite": "LEGACY"}


@needs_winutils
def test_legacy_write_is_julian_before_1582_and_identity_after(spark, tmp_path):
    file = write(spark, tmp_path / "legacy", run_conf.NIGHTLY_PARITY_CONF)
    meta = pq.read_metadata(file)
    keys = set(meta.metadata)
    assert {b"org.apache.spark.legacyDateTime", b"org.apache.spark.legacyINT96"} <= keys
    if b"org.apache.spark.timeZone" in keys:
        assert meta.metadata[b"org.apache.spark.timeZone"] == b"UTC"
    assert meta.schema.column(2).physical_type == "INT96"                    # the default EDPSPARK timestamp type

    days, millis = raw(file)
    for value, day_count, ms in zip(VALUES, days, millis):
        ts = stamp(value)
        day = ts.date()
        clock_ms = (ts - dt.datetime.combine(day, dt.time())) // dt.timedelta(milliseconds=1)
        if day >= CUTOVER:
            expected = proleptic_days(day)                                    # identity
        elif day >= GAP_START:
            expected = proleptic_days(CUTOVER)                                # not in the hybrid calendar
        else:
            expected = julian_days(day)                                       # rebased: what ADW reads back as `day`
            assert expected != proleptic_days(day), value
        assert (day_count, ms) == (expected, expected * 86_400_000 + clock_ms), value
    assert julian_days(dt.date(1, 1, 1)) - proleptic_days(dt.date(1, 1, 1)) == -2      # CORRECTED showed +2 days
    assert julian_days(dt.date(1492, 9, 24)) - proleptic_days(dt.date(1492, 9, 24)) == 9  # CORRECTED showed -9 days

    back = spark.read.parquet(str(file)).orderBy("id").selectExpr(
        "CAST(d AS STRING)", "date_format(ts, 'yyyy-MM-dd HH:mm:ss.SSSSSS')").collect()
    expected_back = [(v[:10], v if "." in v else v + ".000000") for v in VALUES]
    # 1582-10-05 .. 1582-10-14 do not exist in the hybrid calendar: a LEGACY write stores them as 1582-10-15 and Spark
    # reads that day back; every other value round-trips unchanged.
    gap = VALUES.index("1582-10-14 00:00:00")
    expected_back[gap] = ("1582-10-15", "1582-10-15 00:00:00.000000")
    assert [tuple(r) for r in back] == expected_back


@needs_winutils
def test_corrected_write_is_proleptic(spark, tmp_path):
    """The previous run setting: no rebase, no flags, so ADW shows the pre-1582 values moved."""
    corrected = {k: "CORRECTED" for k in REBASE_KEYS}
    file = write(spark, tmp_path / "corrected", corrected)
    keys = set(pq.read_metadata(file).metadata)
    assert not {b"org.apache.spark.legacyDateTime", b"org.apache.spark.legacyINT96"} & keys
    days, _ = raw(file)
    assert days == [proleptic_days(stamp(v).date()) for v in VALUES]
