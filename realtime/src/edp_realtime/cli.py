"""Command line.

  edp-realtime run --config config/tables_pilot.yaml --store data/ [--table SRCC.CASE_ITEMS ...] [--dry-run]
                   [--env-file /opt/realtime/.env]
      One cycle per table. --store is a local directory or oci://bucket@namespace/realtime[/...].
      Source from EDP_RT_DSN / EDP_RT_USER / EDP_RT_PASSWORD (environment or --env-file; the environment wins).
      EDP_RT_EXPECT_DB (default CORE) guards against a wrong DSN; EDP_RT_ORACLE_CLIENT_LIB (+ EDP_RT_ORACLE_CONFIG_DIR)
      switches to thick mode for logins thin mode does not support. --dry-run reads Phase A only and writes
      nothing. Exit code 1 if any table ended in ERROR.

  edp-realtime probe-store --store oci://prod@examplens/realtime
      Writes, reads, lists and deletes one object under _probe/ to check the store's permissions.

  edp-realtime show-sql --config config/tables_pilot.yaml --table SRCC.CASE_ITEMS --columns cols.csv
      Prints the Phase A / Phase B statements for review. cols.csv: COLUMN_NAME,DATA_TYPE,DATA_LENGTH
      (ALL_TAB_COLUMNS order). No database access.

  edp-realtime apply --config config/tables_pilot.yaml --store oci://... [--table ...] [--env-file ...]
                     [--from-cycle 20261115T000000Z]
      Stage 2: loads the committed change cycles not loaded yet into LIVE_BASE.LIVE_<OWNER>_<TABLE> (ADW), each
      cycle in one transaction with its RT_LOAD_LOG row. ADW from EDP_RT_ADW_DSN / _USER / _PASSWORD /
      _WALLET_DIR / _WALLET_PASSWORD (thin mode); without EDP_RT_ADW_DSN it does nothing (NOT_CONFIGURED).
      EDP_RT_ADW_EXPECT_DB (default the PROD database) guards against a wrong DSN; EDP_RT_ADW_FROM_CYCLE is the
      default of --from-cycle. Exit code 1 if any table ended in ERROR.

  edp-realtime adw-ddl --config config/tables_pilot.yaml --columns adw/source_columns_pilot.csv
      Prints the LIVE_BASE DDL (load log, LIVE tables and indexes) for review. No database access.

  edp-realtime adw-cur --config config/tables_pilot.yaml --columns adw/source_columns_pilot.csv
                       --base-columns adw/base_columns_cur.csv --map adw/cur_tables.csv
      Prints the grants and CUR_* views (newest version per key from LIVE or BASE). No database access.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import sys
from dataclasses import asdict
from datetime import datetime, timezone

from . import adw, config, sqlbuild
from .cycle import CycleResult, run_table
from .source import OracleSource, init_client
from .store import open_store


def _select(tables: list[config.TableConfig], names: list[str] | None) -> list[config.TableConfig]:
    if not names:
        return tables
    by = {t.fqn: t for t in tables}
    unknown = [n for n in names if n.upper() not in by]
    if unknown:
        raise SystemExit(f"not in the config: {unknown}")
    return [by[n.upper()] for n in names]


def load_env_file(path: str | None) -> None:
    """KEY=VALUE lines into os.environ (existing variables win). Comments and blank lines are skipped."""
    if not path:
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, _, v = line.partition("=")
            os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def cmd_run(args) -> int:
    tables = _select(config.load(args.config), args.table)
    store = open_store(args.store)
    load_env_file(args.env_file)
    env = {k: os.environ.get(k) for k in ("EDP_RT_DSN", "EDP_RT_USER", "EDP_RT_PASSWORD")}
    if not all(env.values()):
        raise SystemExit("set EDP_RT_DSN, EDP_RT_USER and EDP_RT_PASSWORD")
    expect_db = os.environ.get("EDP_RT_EXPECT_DB", "CORE")
    init_client(os.environ.get("EDP_RT_ORACLE_CLIENT_LIB"), os.environ.get("EDP_RT_ORACLE_CONFIG_DIR"))
    failed = 0
    for t in tables:
        if not t.enabled:                         # configured off: no source access, the task still succeeds
            print(json.dumps(asdict(CycleResult(table=t.fqn, status="DISABLED", cycle_id=""))), flush=True)
            continue
        try:
            with OracleSource(env["EDP_RT_DSN"], env["EDP_RT_USER"], env["EDP_RT_PASSWORD"], expect_db=expect_db) as src:
                res = run_table(t, src, store, dry_run=args.dry_run)
        except Exception as e:                    # connection failures: report the table, go on with the next
            res = CycleResult(table=t.fqn, status="ERROR", cycle_id="", error=f"{type(e).__name__}: {e}")
        print(json.dumps(asdict(res)), flush=True)
        failed += res.status == "ERROR"
    return 1 if failed else 0


def cmd_probe_store(args) -> int:
    store = open_store(args.store)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path, body = f"_probe/{stamp}.txt", f"probe {stamp}".encode()
    store.write(path, body)
    ok_read = store.read(path) == body
    ok_list = path in store.list("_probe")
    ok_excl = store.create_exclusive(path, body) is False
    store.delete(path)
    ok_gone = store.read(path) is None
    print(json.dumps({"write": True, "read": ok_read, "list": ok_list, "exclusive_refused": ok_excl, "delete": ok_gone}))
    return 0 if all((ok_read, ok_list, ok_excl, ok_gone)) else 1


def cmd_show_sql(args) -> int:
    t = _select(config.load(args.config), [args.table])[0]
    with open(args.columns, newline="", encoding="utf-8") as f:
        cols = [sqlbuild.Column(r["COLUMN_NAME"], r["DATA_TYPE"], int(r.get("DATA_LENGTH") or 0)) for r in csv.DictReader(f)]
    print("-- Phase A\n" + sqlbuild.phase_a_sql(t, cols, has_lo=t.window.kind != "full") + "\n")
    print(f"-- Phase B (batch of {t.phase_b_batch}; shown for 2 keys)\n" + sqlbuild.phase_b_sql(t, cols, 2))
    return 0


PROD_ADW = "EXAMPLEDB_EDPPROD"


def adw_connect():
    """Thin-mode connection to ADW with the instance wallet, or None when ADW is not configured."""
    import oracledb
    dsn = os.environ.get("EDP_RT_ADW_DSN")
    if not dsn:
        return None
    wallet = os.environ.get("EDP_RT_ADW_WALLET_DIR")
    conn = oracledb.connect(user=os.environ["EDP_RT_ADW_USER"], password=os.environ["EDP_RT_ADW_PASSWORD"], dsn=dsn,
                            config_dir=wallet, wallet_location=wallet,
                            wallet_password=os.environ.get("EDP_RT_ADW_WALLET_PASSWORD"))
    expect = os.environ.get("EDP_RT_ADW_EXPECT_DB", PROD_ADW)
    with conn.cursor() as c:
        c.execute("SELECT SYS_CONTEXT('USERENV','DB_NAME'), USER FROM dual")
        db, user = c.fetchone()
    if expect and db != expect:
        conn.close()
        raise RuntimeError(f"ADW: connected to {db}, expected {expect}")
    if user != adw.SCHEMA:
        conn.close()
        raise RuntimeError(f"ADW: connected as {user}, expected {adw.SCHEMA}")
    return conn


def cmd_apply(args) -> int:
    tables = [t for t in _select(config.load(args.config), args.table) if t.enabled]
    load_env_file(args.env_file)
    from_cycle = args.from_cycle or os.environ.get("EDP_RT_ADW_FROM_CYCLE") or None
    conn = adw_connect()
    if conn is None:
        for t in tables:
            print(json.dumps(asdict(adw.ApplyResult(table=t.fqn, status="NOT_CONFIGURED"))), flush=True)
        return 0
    store, failed = open_store(args.store), 0
    try:
        sink = adw.Sink(conn)
        for t in tables:
            res = adw.apply_table(t, store, sink, from_cycle=from_cycle)
            print(json.dumps(asdict(res)), flush=True)
            failed += res.status in ("ERROR", "SCHEMA_CHANGE")     # both fail the Airflow task: visible
    finally:
        conn.close()
    return 1 if failed else 0


def cmd_adw_ddl(args) -> int:
    tables = config.load(args.config)
    cols = adw.load_source_columns(args.columns)
    missing = [t.fqn for t in tables if t.fqn not in cols]
    if missing:
        raise SystemExit(f"no source columns for {missing}")
    print("-- " + "=" * 100)
    print(f"-- LIVE_BASE objects: load log, schema log + LIVE table and index for {len(tables)} tables.        PROD")
    print(f"-- Generated by `edp-realtime adw-ddl` from {os.path.basename(args.columns)} (source ALL_TAB_COLUMNS);")
    print("-- regenerate, do not edit. Run as ADMIN after 01_create_live_base_user_prod.sql.")
    print(f"-- Rollback: DROP TABLE per object, or DROP USER {adw.SCHEMA} CASCADE (nothing else depends on it).")
    print("-- " + "=" * 100)
    print("WHENEVER SQLERROR EXIT FAILURE\n")
    print("BEGIN\n  IF SYS_CONTEXT('USERENV', 'DB_NAME') <> '" + PROD_ADW + "' THEN\n"
          "    RAISE_APPLICATION_ERROR(-20001, 'not the PROD database: '||SYS_CONTEXT('USERENV', 'DB_NAME'));\n"
          "  END IF;\nEND;\n/\n")
    print(adw.log_ddl() + ";\n")
    print(adw.schema_log_ddl() + ";\n")
    for t in tables:
        print(f"-- {t.fqn}: {len(cols[t.fqn])} source columns, key {', '.join(t.key)}")
        print(adw.live_ddl(t, cols[t.fqn]) + ";")
        print(adw.live_index_ddl(t) + ";\n")
    return 0


def cmd_adw_cur(args) -> int:
    tables = {t.fqn: t for t in config.load(args.config)}
    live = adw.load_source_columns(args.columns)
    base = adw.load_source_columns(args.base_columns)
    cur = adw.load_cur_map(args.map)
    unknown = [k for k in cur if k not in tables]
    if unknown:
        raise SystemExit(f"not in the config: {unknown}")
    print("-- " + "=" * 100)
    print(f"-- LIVE_BASE CUR_* views: newest version per key from LIVE or BASE, {len(cur)} tables.        PROD")
    print(f"-- Generated by `edp-realtime adw-cur` from {os.path.basename(args.map)}, {os.path.basename(args.base_columns)}")
    print(f"-- (BASE ALL_TAB_COLUMNS) and {os.path.basename(args.columns)}; regenerate, do not edit. Run as ADMIN after 02.")
    print(f"-- Version time: LIVE EDP_RT_READ_TIME vs BASE LOAD_DT ({adw.LOAD_DT_FORMAT}, offset {adw.LOAD_DT_OFFSET_HOURS} h);"
          " BASE wins a tie.")
    print(f"-- Rollback: DROP VIEW per view; REVOKE the grants below.")
    print("-- " + "=" * 100)
    print("WHENEVER SQLERROR EXIT FAILURE\n")
    print("BEGIN\n  IF SYS_CONTEXT('USERENV', 'DB_NAME') <> '" + PROD_ADW + "' THEN\n"
          "    RAISE_APPLICATION_ERROR(-20001, 'not the PROD database: '||SYS_CONTEXT('USERENV', 'DB_NAME'));\n"
          "  END IF;\nEND;\n/\n")
    print(f"-- direct grants: a view ignores its owner's role grants\nGRANT CREATE VIEW TO {adw.SCHEMA};")
    for b in sorted(set(cur.values())):
        print(f"GRANT SELECT ON {b} TO {adw.SCHEMA};")
    print()
    for fqn, b in cur.items():
        if b not in base:
            raise SystemExit(f"no BASE columns for {b}")
        print(f"-- {fqn} -> {b}: {len(base[b])} BASE columns")
        print(adw.cur_view_ddl(tables[fqn], b, live[fqn], base[b]) + ";\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="edp-realtime", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--config", required=True)
    r.add_argument("--store", required=True, help="local directory or oci://bucket@namespace/realtime")
    r.add_argument("--table", action="append")
    r.add_argument("--dry-run", action="store_true")
    r.add_argument("--env-file")
    pr = sub.add_parser("probe-store")
    pr.add_argument("--store", required=True)
    s = sub.add_parser("show-sql")
    s.add_argument("--config", required=True)
    s.add_argument("--table", required=True)
    s.add_argument("--columns", required=True)
    a = sub.add_parser("apply")
    a.add_argument("--config", required=True)
    a.add_argument("--store", required=True)
    a.add_argument("--table", action="append")
    a.add_argument("--env-file")
    a.add_argument("--from-cycle", help="ignore change cycles before this id (e.g. files written before a fix)")
    d = sub.add_parser("adw-ddl")
    d.add_argument("--config", required=True)
    d.add_argument("--columns", required=True)
    v = sub.add_parser("adw-cur")
    v.add_argument("--config", required=True)
    v.add_argument("--columns", required=True, help="source ALL_TAB_COLUMNS (LIVE columns)")
    v.add_argument("--base-columns", required=True, help="BASE ALL_TAB_COLUMNS of the mapped tables")
    v.add_argument("--map", required=True, help="CSV TABLE,BASE_TABLE")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return {"run": cmd_run, "probe-store": cmd_probe_store, "show-sql": cmd_show_sql, "apply": cmd_apply,
            "adw-ddl": cmd_adw_ddl, "adw-cur": cmd_adw_cur}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
