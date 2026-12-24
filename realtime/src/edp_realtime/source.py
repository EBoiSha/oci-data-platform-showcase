"""Source access. Read-only: the code only runs SELECTs, inside a read-only transaction where the database allows it.

A new connection is opened for every cycle: the JDBC path to CORE standby drops sessions that sit idle for about
13-15 minutes, which is the length of a cycle.

Thick mode: some logins need it (python-oracledb's thin mode does not support every authentication type). EDP_RT_ORACLE_CLIENT_LIB points at an Oracle Instant Client; the
process then switches to thick mode once, with EDP_RT_ORACLE_CONFIG_DIR as its network configuration.
"""
from __future__ import annotations

import logging
from datetime import datetime
from decimal import Decimal
from typing import Protocol

import pandas as pd

from . import sqlbuild
from .config import TableConfig

log = logging.getLogger(__name__)
KEY_SEP = "\x1f"
_thick = False


def init_client(lib_dir: str | None, config_dir: str | None = None) -> bool:
    """Switch python-oracledb to thick mode (once per process). Returns True when thick mode is on."""
    global _thick
    if not lib_dir or _thick:
        return _thick
    import oracledb
    oracledb.init_oracle_client(lib_dir=lib_dir, config_dir=config_dir or None)
    _thick = True
    log.info("thick mode: Oracle client %s", ".".join(map(str, oracledb.clientversion())))
    return True


class Source(Protocol):
    def now(self) -> datetime: ...
    def max_key(self, t: TableConfig) -> int | None: ...
    def phase_a(self, t: TableConfig, lo) -> pd.DataFrame: ...                 # KEY, HASH
    def phase_b(self, t: TableConfig, keys: list[str]) -> pd.DataFrame: ...    # source columns + KEY, HASH


def join_key(parts) -> str:
    return KEY_SEP.join("" if p is None else str(p) for p in parts)


def _numbers_as_decimal(cursor, metadata):
    """Output type handler: NUMBER columns as Decimal. As float, NUMBER(16,4), NUMBER(19) and wider lose digits
    (and a NULL turns a whole integer column into float64 in pandas); the change rows must carry the exact value."""
    import oracledb
    if metadata.type_code is oracledb.DB_TYPE_NUMBER:
        return cursor.var(Decimal, arraysize=cursor.arraysize)


class OracleSource:
    def __init__(self, dsn: str, user: str, password: str, *, expect_db: str | None = "CORE",
                 call_timeout_s: int = 600, arraysize: int = 10_000):
        self.dsn, self.user, self._password, self.expect_db = dsn, user, password, expect_db
        self.call_timeout_ms, self.arraysize = call_timeout_s * 1000, arraysize
        self.conn = None
        self.read_only_txn = False
        self._cols: dict[str, list[sqlbuild.Column]] = {}

    def __enter__(self):
        import oracledb
        self.conn = oracledb.connect(user=self.user, password=self._password, dsn=self.dsn)
        self.conn.call_timeout = self.call_timeout_ms
        with self.conn.cursor() as c:
            c.execute("ALTER SESSION SET TIME_ZONE = '+01:00'")
            c.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'")
            try:                                        # must be the first statement of the transaction
                c.execute("SET TRANSACTION READ ONLY")
                self.read_only_txn = True
            except oracledb.DatabaseError as e:         # not available on every standby; phases then read apart
                log.warning("read-only transaction not available: %s", e)
            c.execute("SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM dual")
            db = c.fetchone()[0]
        if self.expect_db and db != self.expect_db:
            self.conn.close()
            self.conn = None
            raise RuntimeError(f"connected to {db}, expected {self.expect_db}")
        return self

    def __exit__(self, *exc):
        if self.conn is not None:
            try:
                self.conn.rollback()
            finally:
                self.conn.close()
                self.conn = None

    def _rows(self, sql: str, binds: dict | None = None, decimals: bool = False) -> tuple[list[str], list[tuple]]:
        with self.conn.cursor() as c:
            c.arraysize = self.arraysize
            c.prefetchrows = self.arraysize + 1
            if decimals:
                c.outputtypehandler = _numbers_as_decimal
            c.execute(sql, binds or {})
            names = [d[0] for d in c.description]
            rows = []
            while batch := c.fetchmany():
                rows.extend(batch)
        return names, rows

    def columns(self, t: TableConfig) -> list[sqlbuild.Column]:
        if t.fqn not in self._cols:
            _, rows = self._rows(sqlbuild.COLUMNS_SQL, {"owner": t.owner, "name": t.name})
            if not rows:
                raise ValueError(f"{t.fqn}: no columns visible to {self.user}")
            self._cols[t.fqn] = [sqlbuild.Column(n, d, int(l or 0), None if p is None else int(p), None if s is None else int(s))
                                 for n, d, l, p, s in rows]
        return self._cols[t.fqn]

    def now(self) -> datetime:
        return self._rows("SELECT SYSDATE FROM dual")[1][0][0]

    def max_key(self, t: TableConfig) -> int | None:
        v = self._rows(sqlbuild.max_key_sql(t))[1][0][0]
        return None if v is None else int(v)

    def phase_a(self, t: TableConfig, lo) -> pd.DataFrame:
        sql = sqlbuild.phase_a_sql(t, self.columns(t), has_lo=lo is not None)
        names, rows = self._rows(sql, {"lo": lo} if lo is not None else None)
        n = len(t.key)
        return pd.DataFrame({"KEY": [join_key(r[:n]) for r in rows], "HASH": [r[n] for r in rows]})

    def phase_b(self, t: TableConfig, keys: list[str]) -> pd.DataFrame:
        cols, n, size = self.columns(t), len(t.key), t.phase_b_batch
        sql = sqlbuild.phase_b_sql(t, cols, size)       # one statement text for every batch
        frames = []
        for start in range(0, len(keys), size):
            batch = keys[start:start + size]
            batch = batch + [batch[-1]] * (size - len(batch))
            binds = {f"k{i}_{j}": part for i, k in enumerate(batch) for j, part in enumerate(k.split(KEY_SEP))}
            names, rows = self._rows(sql, binds, decimals=True)
            frames.append(pd.DataFrame.from_records(rows, columns=names))
        if not frames:
            return pd.DataFrame()
        df = pd.concat(frames, ignore_index=True)
        kcols = [f"EDP_RT_K{i}" for i in range(n)]
        df["KEY"] = [join_key(r) for r in df[kcols].itertuples(index=False)]
        df = df.drop(columns=kcols).rename(columns={sqlbuild.HASH_COL: "HASH"})
        return df.drop_duplicates("KEY", keep="last")
