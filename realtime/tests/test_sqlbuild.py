from __future__ import annotations

import re

import pytest

from conftest import table
from edp_realtime import sqlbuild
from edp_realtime.config import TableConfig, Window
from edp_realtime.sqlbuild import Column, UnsupportedColumn

COLS = [Column("ID", "NUMBER", 22), Column("NAME", "VARCHAR2", 100), Column("CREATED", "DATE", 7),
        Column("TS", "TIMESTAMP(6)", 11), Column("TZ", "TIMESTAMP(6) WITH TIME ZONE", 13),
        Column("BIN", "RAW", 16), Column("NNAME", "NVARCHAR2", 40)]


def test_norm_expr_per_type():
    got = {c.name: sqlbuild.norm_expr(c)[0] for c in COLS}
    assert got == {"ID": "TO_CHAR(ID,'TM9')", "NAME": "NAME", "CREATED": "TO_CHAR(CREATED,'YYYYMMDDHH24MISS')",
                   "TS": "TO_CHAR(TS,'YYYYMMDDHH24MISSFF9')", "TZ": "TO_CHAR(TZ,'YYYYMMDDHH24MISSFF9TZH:TZM')",
                   "BIN": "RAWTOHEX(BIN)", "NNAME": "TO_CHAR(NNAME)"}


@pytest.mark.parametrize("dtype", ["CLOB", "BLOB", "NCLOB", "LONG", "XMLTYPE", "SDO_GEOMETRY"])
def test_lob_and_unknown_types_are_refused(dtype):
    with pytest.raises(UnsupportedColumn):
        sqlbuild.norm_expr(Column("X", dtype, 4000))


def test_small_table_single_hash():
    h = sqlbuild.hash_expr(COLS)
    assert h.count("STANDARD_HASH") == 1 and "||CHR(31)||" in h


def test_wide_table_is_chunked_below_4000_bytes():
    cols = [Column(f"C{i}", "VARCHAR2", 1000) for i in range(20)] + [Column("BIG", "VARCHAR2", 4000)]
    length = {c.name: c.data_length for c in cols}
    chunks = sqlbuild._chunks(cols)
    assert len(chunks) > 1
    for ch in chunks:                    # maximum payload of every chunk stays below the 4000-byte limit
        names = re.findall(r"\b(C\d+|BIG)\b", ch)
        assert sum(length[n] for n in names) + len(names) - 1 <= 4000
    assert "NVL(BIG,CHR(30))" in chunks   # one 4000-byte column alone, no room for a delimiter
    h = sqlbuild.hash_expr(cols)
    assert h.startswith("RAWTOHEX(STANDARD_HASH(RAWTOHEX(STANDARD_HASH(")


def test_phase_a_predicates():
    full, kr, cr, st = (table("full"), table("key_range", "ID", keys_back=5),
                        table("created", "CREATED", days=3), table("stamp", "TS", overlap_minutes=1))
    assert "WHERE" not in sqlbuild.phase_a_sql(full, COLS, has_lo=True)
    assert sqlbuild.phase_a_sql(kr, COLS, has_lo=True).endswith("FROM SRCC.T WHERE ID > :lo")
    assert sqlbuild.phase_a_sql(cr, COLS, has_lo=True).endswith("WHERE CREATED >= :lo")
    assert sqlbuild.phase_a_sql(st, COLS, has_lo=True).endswith("WHERE TS >= :lo")
    assert "WHERE" not in sqlbuild.phase_a_sql(kr, COLS, has_lo=False)
    assert " OR " not in sqlbuild.phase_a_sql(cr, COLS, has_lo=True)
    assert sqlbuild.phase_a_sql(full, COLS, True).startswith("SELECT TO_CHAR(ID,'TM9') AS EDP_RT_K0, ")


def test_phase_b_single_and_composite_keys():
    one = sqlbuild.phase_b_sql(table("full"), COLS, 3)
    assert "WHERE ID IN (TO_NUMBER(:k0_0), TO_NUMBER(:k1_0), TO_NUMBER(:k2_0))" in one
    comp = TableConfig("SRCC", "T", ("ID", "NAME"), Window("full"))
    sql = sqlbuild.phase_b_sql(comp, COLS, 2)
    assert "WHERE (ID, NAME) IN ((TO_NUMBER(:k0_0), :k0_1), (TO_NUMBER(:k1_0), :k1_1))" in sql
    assert "AS EDP_RT_K0" in sql and "AS EDP_RT_K1" in sql and "AS EDP_RT_HASH" in sql


def test_missing_key_column_is_reported():
    t = TableConfig("SRCC", "T", ("NOPE",), Window("full"))
    with pytest.raises(ValueError, match="NOPE"):
        sqlbuild.phase_a_sql(t, COLS, True)


def test_non_plain_identifiers_are_quoted():
    assert sqlbuild._q("REQUEST_REF") == "REQUEST_REF"
    assert sqlbuild._q("mixedCase") == '"mixedCase"'
