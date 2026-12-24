from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from conftest import FakeSource, table
from edp_realtime import adw
from edp_realtime.adw import SourceColumn
from edp_realtime.cycle import run_table

T0 = datetime(2026, 11, 14, 10, 0)
U0 = datetime(2026, 11, 14, 7, 0, tzinfo=timezone.utc)


def col(name, data_type, length=0, precision=None, scale=None, cid=1):
    return SourceColumn("SRCC", "T", cid, name, data_type, length, precision, scale)


@pytest.mark.parametrize("c, expected", [
    (col("A", "VARCHAR2", 50), "VARCHAR2(150)"),
    (col("A", "VARCHAR2", 4000), "VARCHAR2(12000)"),
    (col("A", "VARCHAR2", 20000), "VARCHAR2(32767)"),
    (col("A", "CHAR", 1), "VARCHAR2(3)"),
    (col("A", "NUMBER", 22, 8, 0), "NUMBER(8)"),
    (col("A", "NUMBER", 22, 16, 4), "NUMBER(16,4)"),
    (col("A", "NUMBER", 22), "NUMBER"),
    (col("A", "NUMBER", 22, None, 0), "NUMBER(*,0)"),
    (col("A", "DATE", 7), "DATE"),
    (col("A", "TIMESTAMP(6)", 11), "TIMESTAMP(6)"),
])
def test_live_types(c, expected):
    assert adw.live_type(c) == expected


def test_live_type_refuses_lobs():
    with pytest.raises(ValueError, match="no LIVE type"):
        adw.live_type(col("A", "CLOB", 4000))


def test_live_ddl_has_meta_columns_and_checks_the_key():
    t = table("full")
    ddl = adw.live_ddl(t, [col("ID", "NUMBER", 22, 10, 0), col("V", "VARCHAR2", 10, cid=2)])
    assert ddl.startswith("CREATE TABLE LIVE_BASE.LIVE_SRCC_T (")
    for name in ("EDP_RT_OP", "EDP_RT_HASH", "EDP_RT_CYCLE_ID", "EDP_RT_READ_TIME", "EDP_RT_LOAD_TIME"):
        assert name in ddl
    assert "ID" in adw.live_index_ddl(t) and "EDP_RT_READ_TIME" in adw.live_index_ddl(t)
    with pytest.raises(ValueError, match="key column"):
        adw.live_ddl(t, [col("V", "VARCHAR2", 10)])


class FakeSink:
    """RT_LOAD_LOG + LIVE in memory, with the log's primary key."""

    def __init__(self, columns: dict[str, adw.LiveColumn] | None = None):
        self.log: dict[tuple[str, str], int] = {}
        self.live: list[dict] = []
        self.fail_on: str | None = None
        self.columns = AnyColumns() if columns is None else dict(columns)   # None: LIVE accepts any column
        self.altered: list[tuple[str, str]] = []
        self.schema_log: dict[tuple, tuple] = {}

    def loaded(self, t):
        return {c for (tb, c) in self.log if tb == t.fqn}

    def live_columns(self, t):
        return self.columns

    def add_column(self, t, column, live_type_text):
        self.altered.append((column, live_type_text))
        n = live_type_text.split("(")[0]
        self.columns[column] = adw.LiveColumn(n, int(live_type_text.split("(")[1].rstrip(")")) if n == "VARCHAR2" else 22,
                                              None, None)

    def log_schema(self, t, column, cycle, action, source_type, before, after, detail):
        self.schema_log.setdefault((t.fqn, column, cycle, action), (source_type, before, after, detail))

    def load_cycle(self, t, cycle, cols, rows):
        if self.fail_on == cycle:
            raise RuntimeError("ADW down")
        if (t.fqn, cycle) in self.log:
            return 0
        unknown = [c for c in cols if c not in self.columns]
        if unknown:
            raise RuntimeError(f"ORA-00904: {unknown[0]}: invalid identifier")
        self.live += [dict(zip(cols, r)) for r in rows]
        self.log[(t.fqn, cycle)] = len(rows)
        return len(rows)


class AnyColumns(dict):
    """LIVE that has every column (tests that are not about schema changes)."""

    def __contains__(self, key):
        return True


def run_cycles(t, src, store, n, change):
    for i in range(n):
        src._now = T0 + timedelta(minutes=15 * i)
        change(src, i)
        assert run_table(t, src, store, now_utc=U0 + timedelta(minutes=15 * i)).status == "OK"


def test_apply_loads_each_committed_cycle_once(store):
    t = table("full")
    src = FakeSource({(1,): {"ID": 1, "V": "a", "AMT": Decimal("1234567890123.4567")}}, T0)

    def change(s, i):
        if i:
            s.rows[(1,)]["V"] = f"v{i}"
    run_cycles(t, src, store, 3, change)          # bootstrap + 2 updates = 3 change files
    sink = FakeSink()
    r = adw.apply_table(t, store, sink)
    assert (r.status, r.cycles, r.rows) == ("OK", 3, 3)
    assert [x["EDP_RT_OP"] for x in sink.live] == ["I", "U", "U"]
    assert sink.live[0]["AMT"] == Decimal("1234567890123.4567")     # exact, not a float
    assert isinstance(sink.live[0]["EDP_RT_READ_TIME"], datetime)
    again = adw.apply_table(t, store, sink)
    assert (again.cycles, again.rows) == (0, 0) and len(sink.live) == 3


def test_apply_catches_up_after_an_outage_and_respects_from_cycle(store):
    t = table("full")
    src = FakeSource({(1,): {"ID": 1, "V": "a"}}, T0)

    def change(s, i):
        s.rows[(1,)]["V"] = f"v{i}"
    run_cycles(t, src, store, 4, change)
    cycles = adw.change_cycles(store, t)
    sink = FakeSink()
    sink.fail_on = cycles[2]
    r = adw.apply_table(t, store, sink)
    assert r.status == "ERROR" and r.cycles == 2               # stops at the failure, keeps what was loaded
    sink.fail_on = None
    assert adw.apply_table(t, store, sink).cycles == 2         # the rest in the next run
    late = FakeSink()
    assert adw.apply_table(t, store, late, from_cycle=cycles[3]).cycles == 1


def test_apply_ignores_cycles_after_the_commit_point(store):
    t = table("full")
    src = FakeSource({(1,): {"ID": 1, "V": "a"}}, T0)
    run_cycles(t, src, store, 1, lambda s, i: None)
    # a later cycle wrote its changes but crashed before CURRENT.json
    store.write("SRCC/T/changes/cycle=20991231T000000Z/part-0.parquet",
                store.read(f"SRCC/T/changes/cycle={adw.change_cycles(store, t)[0]}/part-0.parquet"))
    assert adw.pending(store, t, set()) == adw.change_cycles(store, t)[:1]


def test_no_cycle_yet_means_nothing_pending(store):
    assert adw.pending(store, table("full"), set()) == []


def test_apply_without_adw_settings_does_nothing(tmp_path, monkeypatch, capsys):
    from edp_realtime import cli
    monkeypatch.delenv("EDP_RT_ADW_DSN", raising=False)
    cfg = tmp_path / "t.yaml"
    cfg.write_text("tables: [{table: SRCC.T, key: [ID], window: {kind: full}}]", encoding="utf-8")
    assert cli.main(["apply", "--config", str(cfg), "--store", str(tmp_path / "s")]) == 0
    assert '"status": "NOT_CONFIGURED"' in capsys.readouterr().out


def bcol(name, data_type, length=0, precision=None, scale=None, cid=1):
    return SourceColumn("BASE_X", "BASE_T", cid, name, data_type, length, precision, scale)


def test_cur_view_casts_live_to_base_and_fills_bookkeeping():
    t = table("full")
    live = [col("ID", "NUMBER", 22, 10, 0), col("D", "DATE", 7, cid=2), col("V", "VARCHAR2", 10, cid=3),
            col("NEWCOL", "VARCHAR2", 5, cid=4)]
    base = [bcol("LOAD_DT", "VARCHAR2", 25), bcol("ID", "VARCHAR2", 4000, cid=2), bcol("D", "TIMESTAMP(9)", 11, cid=3),
            bcol("V", "VARCHAR2", 4000, cid=4), bcol("EDP_ROW_HASH", "RAW", 2000, cid=5), bcol("IS_DELETED", "VARCHAR2", 1, cid=6)]
    ddl = adw.cur_view_ddl(t, "BASE_X.BASE_T", live, base)
    assert ddl.startswith("CREATE OR REPLACE VIEW LIVE_BASE.CUR_SRCC_T AS")
    assert "TO_CHAR(l.ID) AS ID" in ddl and "CAST(l.D AS TIMESTAMP(9)) AS D" in ddl and "l.V AS V" in ddl
    assert "b.ID = TO_CHAR(l.ID)" in ddl                          # key compared in BASE's type
    assert "CAST(NULL AS RAW(2000)) AS EDP_ROW_HASH" in ddl and "CAST('N' AS VARCHAR2(1)) AS IS_DELETED" in ddl
    assert "NEWCOL" not in ddl                                    # the view has BASE's columns only
    assert ">= l.EDP_RT_READ_TIME" in ddl and "l.EDP_RT_READ_TIME >" in ddl      # BASE wins a tie


def test_cur_view_needs_key_and_load_dt_in_base():
    t = table("full")
    live = [col("ID", "NUMBER", 22, 10, 0)]
    with pytest.raises(ValueError, match="key column"):
        adw.cur_view_ddl(t, "B.T", live, [bcol("LOAD_DT", "VARCHAR2", 25)])
    with pytest.raises(ValueError, match="LOAD_DT"):
        adw.cur_view_ddl(t, "B.T", live, [bcol("ID", "NUMBER", 22, 10, 0)])


def lc(t, length=0, precision=None, scale=None):
    return adw.LiveColumn(t, length, precision, scale)


@pytest.mark.parametrize("live, src, stop", [
    (lc("VARCHAR2", 30), col("V", "VARCHAR2", 10), None),                       # 10 x 3 = 30 fits
    (lc("VARCHAR2", 30), col("V", "VARCHAR2", 20), "needs VARCHAR2(60)"),        # source got longer
    (lc("NUMBER", 22, 8, 0), col("N", "NUMBER", 22, 8, 0), None),
    (lc("NUMBER", 22, 8, 0), col("N", "NUMBER", 22, 10, 0), "does not fit"),     # more digits
    (lc("NUMBER", 22, 8, 0), col("N", "NUMBER", 22, 9, 1), "does not fit"),      # a decimal place
    (lc("NUMBER", 22, 8, 0), col("N", "NUMBER", 22), "unbounded"),
    (lc("NUMBER", 22), col("N", "NUMBER", 22, 12, 2), None),                     # LIVE NUMBER takes anything
    (lc("DATE", 7), col("D", "DATE", 7), None),
    (lc("DATE", 7), col("D", "TIMESTAMP(6)", 11), "needs TIMESTAMP(6)"),
    (lc("NUMBER", 22), col("N", "VARCHAR2", 10), "is text"),
])
def test_schema_fit_of_existing_columns(live, src, stop):
    act = adw.schema_actions([src.name], {src.name: src}, {src.name: live})
    assert act.adds == []
    if stop is None:
        assert act.stops == []
    else:
        assert len(act.stops) == 1 and stop in act.stops[0][1]


def test_schema_new_column_is_added_with_the_live_type_rules():
    act = adw.schema_actions(["ID", "NOTE", "EDP_RT_OP"], {"NOTE": col("NOTE", "VARCHAR2", 255)},
                             {"ID": lc("NUMBER", 22), "EDP_RT_OP": lc("VARCHAR2", 1)})
    assert act.adds == [("NOTE", "VARCHAR2(765)", "VARCHAR2(255)")] and act.stops == []


def test_schema_new_column_without_source_type_or_unsupported_stops():
    act = adw.schema_actions(["NEW"], None, {})
    assert act.stops and "no source type" in act.stops[0][1]
    act = adw.schema_actions(["DOC"], {"DOC": col("DOC", "CLOB", 4000)}, {})
    assert act.stops and "no LIVE type" in act.stops[0][1]


class ColumnSource(FakeSource):
    """FakeSource that also reports its column definitions, like the Oracle source."""

    def __init__(self, rows, now, columns):
        super().__init__(rows, now)
        self.cols = columns

    def columns(self, t):
        from edp_realtime.sqlbuild import Column
        return [Column(c.name, c.data_type, c.data_length, c.precision, c.scale) for c in self.cols]


BASE_COLS = [col("ID", "NUMBER", 22, 10, 0), col("V", "VARCHAR2", 10, cid=2)]
LIVE_BASE = {"ID": lc("NUMBER", 22, 10, 0), "V": lc("VARCHAR2", 30),
             **{n: lc("VARCHAR2", 32) for n, _ in adw.META_COLUMNS}}


def test_apply_adds_a_new_source_column_and_loads_the_cycle(store):
    t = table("full")
    src = ColumnSource({(1,): {"ID": 1, "V": "a"}}, T0, list(BASE_COLS))

    def change(s, i):
        if i == 1:                                     # the source table gains a column
            s.cols.append(col("NOTE", "VARCHAR2", 255, cid=3))
            for r in s.rows.values():
                r["NOTE"] = None
        if i == 2:
            s.rows[(1,)]["NOTE"] = "hello"
    run_cycles(t, src, store, 3, change)
    sink = FakeSink(LIVE_BASE)
    r = adw.apply_table(t, store, sink)
    assert (r.status, r.cycles, r.columns_added) == ("OK", 3, ["NOTE"])
    assert sink.altered == [("NOTE", "VARCHAR2(765)")]
    added = [k for k in sink.schema_log if k[3] == "ADDED"]
    assert len(added) == 1 and added[0][1] == "NOTE"
    assert sink.live[-1]["NOTE"] == "hello"


def test_apply_stops_on_a_change_that_does_not_fit_and_logs_it_once(store):
    t = table("full")
    src = ColumnSource({(1,): {"ID": 1, "V": "a"}}, T0, list(BASE_COLS))

    def change(s, i):
        if i == 1:                                     # V grows from 10 to 50 bytes at the source
            s.cols[1] = col("V", "VARCHAR2", 50, cid=2)
            s.rows[(1,)]["V"] = "b"
    run_cycles(t, src, store, 3, change)
    sink = FakeSink(LIVE_BASE)
    r = adw.apply_table(t, store, sink)
    assert r.status == "SCHEMA_CHANGE" and r.cycles == 1 and r.pending_left >= 1
    assert "V: needs VARCHAR2(150), LIVE has VARCHAR2(30)" in r.error and sink.altered == []
    again = adw.apply_table(t, store, sink)            # next run: still stopped at the same cycle, logged once
    assert again.status == "SCHEMA_CHANGE" and again.cycles == 0
    assert len([k for k in sink.schema_log if k[3] == "STOPPED"]) == 1
    sink.columns["V"] = lc("VARCHAR2", 150)            # LIVE widened by hand: the rest loads
    assert adw.apply_table(t, store, sink).status == "OK"


def test_source_columns_csv(tmp_path):
    p = tmp_path / "cols.csv"
    p.write_text("OWNER,TABLE_NAME,COLUMN_ID,COLUMN_NAME,DATA_TYPE,DATA_LENGTH,DATA_PRECISION,DATA_SCALE\n"
                 "SRCC,T,2,V,VARCHAR2,10,,\nSRCC,T,1,ID,NUMBER,22,8,0\n", encoding="utf-8")
    cols = adw.load_source_columns(str(p))["SRCC.T"]
    assert [c.name for c in cols] == ["ID", "V"] and adw.live_type(cols[0]) == "NUMBER(8)"
