#!/usr/bin/env python3
"""vm_extract.py: reload a table from its Oracle or SQL Server source into a new slice without Spark (no Data Flow pool).

Does what the 2.x ingestion job (batch_ingestion IngestionJob, Oracle source) does for one run, on a dbt VM:

  spec     (as ocarun, ADW)   columns of the source table from ETLUSER.EDP_COLUMN_REGISTRY (COLUMN_ID order) -> spec.json
  extract  (as the source login's user, e.g. airflow) SELECT with the job's casts -> EDP_ROW_HASH + EDP_ETL_* -> one parquet file like Spark's
                              -> scratch prefix (default) or, with --live --confirm, a NEW slice in the _DELTA folder

The RAW slice is then made from that delta with `vm_raw_remake.py live` (unchanged). Watermark, context rows, audit,
other slices: untouched. `vm_raw_remake.py pilot --delta-bucket <scratch>` on the scratch output counts how many of the
re-extracted rows are already in RAW (= hash parity with Spark).

Spark parity (runner/dist/batch_ingestion-0.3.0.py, IngestionJob 2.x):
  * SELECT: NUMBER/ROWID/RAW -> CAST AS VARCHAR2(2000); DATE -> CAST AS TIMESTAMP; XMLTYPE -> getClobVal(); "DESC" quoted
  * EDP_ROW_HASH = md5(concat(coalesce(col, '') ...)) over every column but ORA_ROWSCN/BLOB/CLOB/XMLTYPE, in COLUMN_ID
    order; UTF-8; lowercase hex; timestamps as 'yyyy-MM-dd HH:mm:ss[.fraction]' (4-digit year, wall time, as Spark in UTC)
  * EDP_ETL_JOB_NAME, EDP_ETL_JOB_TIME ('yyyy-MM-dd HH:mm:ss', local)
  * file layout copied from the newest delta slice of the table (the template): column order, types, INT96, compression,
    Spark footer key-values, every column OPTIONAL; pre-1582 timestamps rebased Gregorian->Julian when the template
    carries the LEGACY keys (as Spark writes). The hash uses the values before the rebase.
Refused: template columns that are not in the DDL (rename/override config), DDL columns missing in the template
(exclude config), an existing target slice, a non-read-only source session.

SQL Server sources (context FORMAT com.microsoft.sqlserver.jdbc.SQLServerDriver, ingestion 2.0.1):
  * no _DELTA row: Spark writes the slice straight into the RAW folder (WRITE_MODE OVERWRITE on that load_dt only), so
    the target is the RAW folder (--direct); the template is the newest RAW slice
  * SELECT as IngestionJob 2.0.1 builds it on the DDL audit (types already mapped to Oracle names): BLOB/RAW ->
    CONVERT(NVARCHAR(MAX), CAST(c AS VARBINARY(MAX)), 1) ('0x...' text); NUMBER with DATA_PRECISION 3 (bit, tinyint)
    -> CAST(c AS INT); everything else as it is
  * no EDP_ROW_HASH (2.0.1 hashes Oracle rows only); uniqueidentifier as upper-case text (as the JDBC driver gives it)
  * login: python-tds (pure Python), ApplicationIntent=ReadOnly, app name edp_tools; only the generated SELECT runs
"""
import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import vm_raw_remake as vr  # noqa: E402
from objstore import make_store, open_parquet  # noqa: E402

HASH = "EDP_ROW_HASH"
ETL_NAME, ETL_TIME = "EDP_ETL_JOB_NAME", "EDP_ETL_JOB_TIME"
NOT_HASHED = ("BLOB", "CLOB", "XMLTYPE")
SPEC_SQL = ("SELECT SCHEMA_NAME, TABLE_NAME, COLUMN_NAME, DATA_TYPE, DATA_PRECISION FROM {o}.EDP_COLUMN_REGISTRY "
            "WHERE TABLE_ID = :t AND IS_ACTIVE = 'Y' ORDER BY COLUMN_ID")   # older DDL versions are IS_ACTIVE='N'
SPEC_CTX_SQL = "SELECT FORMAT, HOST, LOCATION FROM {o}.EDP_JOB_REGISTRY WHERE TABLE_ID = :t"
ORACLE = "oracle.jdbc.driver.OracleDriver"
MSSQL = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
HERE = os.path.dirname(os.path.abspath(__file__))
log, die = vr.log, vr.die


# ------------------------------------------------------------------------------------------------ Spark string forms
def spark_str(v, scale=None) -> str:
    """The string Spark's coalesce(col, '') gives for a JDBC value (session time zone UTC, wall time kept)."""
    if v is None:
        return ""
    if isinstance(v, uuid.UUID):
        return str(v).upper()            # SQL Server uniqueidentifier: the JDBC driver gives upper-case text
    if isinstance(v, datetime):
        s = f"{v.year:04d}-{v.month:02d}-{v.day:02d} {v.hour:02d}:{v.minute:02d}:{v.second:02d}"
        return s + ("." + f"{v.microsecond:06d}".rstrip("0") if v.microsecond else "")
    if isinstance(v, Decimal):
        return format(v.quantize(Decimal(1).scaleb(-scale)) if scale is not None else v, "f")
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def conv(v, t: pa.DataType):
    """A source value for the template column type (strings for cast columns, Decimal for decimals)."""
    if v is None:
        return None
    if (pa.types.is_string(t) or pa.types.is_large_string(t)) and not isinstance(v, str):
        return spark_str(v)
    if pa.types.is_decimal(t) and not isinstance(v, Decimal):
        return Decimal(str(v))
    if pa.types.is_integer(t) and isinstance(v, (Decimal, bool)):
        return int(v)
    return v


def row_hash(vals) -> str:
    return hashlib.md5("".join(vals).encode("utf-8")).hexdigest()


def mssql_ident(name: str) -> str:
    return "[" + name.replace("]", "]]") + "]"


def mssql_select_expr(name: str, typ: str, prec) -> str:
    """IngestionJob 2.0.1 set_data_extraction_query, SQL Server branch (DDL audit types are the mapped Oracle names)."""
    q = mssql_ident(name)
    if typ in ("BLOB", "RAW"):
        return f"CONVERT(NVARCHAR(MAX),CAST({q} AS VARBINARY(MAX)),1)"
    if typ == "NUMBER" and prec is not None and int(prec) == 3:
        return f"CAST({q} AS INT)"
    return q


def select_expr(name: str, typ: str, target: pa.DataType) -> str:
    q = f'"{name}"' if name.upper() == "DESC" else name
    if typ == "XMLTYPE":
        return f"({q}).getClobVal()"
    if typ in ("NUMBER", "ROWID", "RAW") and (pa.types.is_string(target) or pa.types.is_large_string(target)):
        return f"CAST({q} AS VARCHAR2(2000))"
    if typ == "DATE":
        return f"CAST({q} AS TIMESTAMP)"
    return q


# ---------------------------------------------------------------------------------------------------- plan the run
def dec_as_int(fields, phys):
    """True when the file stores its small decimals as integers (Spark non-legacy: INT32/INT64 for precision <= 18)."""
    small = [phys.get(f.name) for f in fields if pa.types.is_decimal(f.type) and f.type.precision <= 18]
    return any(x in ("INT32", "INT64") for x in small)


def template(store, bucket, delta_folder, sl=None):
    """Newest delta slice file (or --template-slice): schema, physical types, footer, compression."""
    objs = [o for o in store.list(bucket, delta_folder) if o[0].endswith(".parquet") and "load_dt=" in o[0]]
    if sl:
        objs = [o for o in objs if f"load_dt={sl}/" in o[0]]
    if not objs:
        die(f"no delta part file in {bucket}/{delta_folder} to copy the layout from")
    name, size = max(objs, key=lambda o: (vr.slice_of(delta_folder, o[0]) or "", o[0]))
    pf = open_parquet(store, bucket, name, size, coerce_int96_timestamp_unit="us")
    phys = {pf.schema.column(i).name: pf.schema.column(i).physical_type for i in range(len(pf.schema))}
    comp = pf.metadata.row_group(0).column(0).compression if pf.metadata.num_row_groups else "SNAPPY"
    return {"name": name, "schema": pf.schema_arrow, "phys": phys, "kv": dict(pf.metadata.metadata or {}),
            "comp": comp}


def build_plan(spec, tpl, where=None):
    if spec.get("format", ORACLE) == MSSQL:
        return build_plan_mssql(spec, tpl, where)
    ddl = [(c[0], c[1]) for c in spec["cols"]]
    ddl_names = {c for c, _ in ddl}
    fields = list(tpl["schema"])
    extra = [f.name for f in fields if f.name not in ddl_names and f.name not in ("ORA_ROWSCN", HASH, ETL_NAME, ETL_TIME)]
    if extra:
        die(f"template columns not in the DDL (rename/override config?): {extra}")
    tnames = {f.name for f in fields}
    missing = [c for c, t in ddl if c not in tnames and c != "ORA_ROWSCN" and t not in NOT_HASHED]
    if missing:
        die(f"DDL columns missing in the template (exclude config?): {missing}")
    types = dict(ddl)
    src = [f for f in fields if f.name in ddl_names or f.name == "ORA_ROWSCN"]
    sel = []
    for f in src:
        expr = "ORA_ROWSCN" if f.name == "ORA_ROWSCN" else select_expr(f.name, types[f.name], f.type)
        alias = f'"{f.name}"' if f.name.upper() == "DESC" else f.name
        sel.append(expr if expr == alias else f"{expr} {alias}")
    md5_cols = [c for c, t in ddl if c != "ORA_ROWSCN" and t not in NOT_HASHED]
    names = [f.name for f in src]
    hf = next((f for f in fields if f.name == HASH), None)
    oracle_hash = hf is not None and (pa.types.is_binary(hf.type) or pa.types.is_large_binary(hf.type))
    if oracle_hash:
        # ingestion 1.0.0 (binary hash): built in Oracle, exactly as IngestionJob 1.0.0 does:
        # STANDARD_HASH(STANDARD_HASH(c1,'MD5') || STANDARD_HASH(c2,'MD5') || ..., 'MD5') over every DDL column but LOBs
        q = [f'"{c}"' if c.upper() == "DESC" else c for c, t in ddl if t not in NOT_HASHED]
        sel.append("STANDARD_HASH(" + " ||".join(f" STANDARD_HASH({c}, 'MD5')" for c in q) + ", 'MD5') " + HASH)
        names.append(HASH)
    sql = f"SELECT {', '.join(sel)} FROM {spec['owner']}.{spec['table']}" + (f" WHERE {where}" if where else "")
    return {"sql": sql, "src": names, "md5_cols": md5_cols, "fields": fields, "oracle_hash": oracle_hash,
            "spark_hash": hf is not None and not oracle_hash}


def build_plan_mssql(spec, tpl, where=None):
    """SQL Server source: every DDL column, no hash (2.0.1 builds EDP_ROW_HASH for Oracle sources only)."""
    ddl = [(c[0], c[1], c[2] if len(c) > 2 else None) for c in spec["cols"]]
    ddl_names = {c[0] for c in ddl}
    fields = list(tpl["schema"])
    if any(f.name in (HASH, "ORA_ROWSCN") for f in fields):
        die(f"template has {HASH}/ORA_ROWSCN, which ingestion 2.0.1 never writes for a SQL Server source")
    extra = [f.name for f in fields if f.name not in ddl_names and f.name not in (ETL_NAME, ETL_TIME)]
    if extra:
        die(f"template columns not in the DDL (rename/override config?): {extra}")
    tnames = {f.name for f in fields}
    missing = [c for c, _, _ in ddl if c not in tnames]
    if missing:
        die(f"DDL columns missing in the template (exclude config?): {missing}")
    meta = {c: (t, p) for c, t, p in ddl}
    src = [f for f in fields if f.name in ddl_names]
    sel = [f"{mssql_select_expr(f.name, *meta[f.name])} AS {mssql_ident(f.name)}" for f in src]
    sql = (f"SELECT {', '.join(sel)} FROM {mssql_ident(spec['owner'])}.{mssql_ident(spec['table'])}"
           + (f" WHERE {where}" if where else ""))
    return {"sql": sql, "src": [f.name for f in src], "md5_cols": [], "fields": fields, "oracle_hash": False,
            "spark_hash": False}


# ---------------------------------------------------------------------------------------------- source connections
def oracle_fetch(src_cfg, sql, arraysize=5000, timeout_s=3600):
    """Read-only Oracle source session (run as the user that owns the login, e.g. airflow). src_cfg (no secrets):
      {"login": "realtime_env", "env_file": "/opt/realtime/.env", "expect_db": "CORE"}   CORE: real-time pipeline login
      {"login": "vault", "dsn": "host:port/service", "user": "EDPUSER", "secret": "<secret OCID>", "expect_db": "..."}
    Thick mode with the Instant Client the real-time pipeline uses; the session must be READ ONLY."""
    import base64
    from edp_realtime.cli import load_env_file
    from edp_realtime.source import init_client, OracleSource
    import oracledb
    oracledb.defaults.fetch_lobs = False
    oracledb.defaults.fetch_decimals = True
    load_env_file(src_cfg.get("env_file", "/opt/realtime/.env"))      # Instant Client paths (+ CORE login)
    init_client(os.environ.get("EDP_RT_ORACLE_CLIENT_LIB"), os.environ.get("EDP_RT_ORACLE_CONFIG_DIR"))
    if src_cfg["login"] == "realtime_env":
        dsn, user, pwd = os.environ["EDP_RT_DSN"], os.environ["EDP_RT_USER"], os.environ["EDP_RT_PASSWORD"]
    elif src_cfg["login"] == "vault":
        import oci
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        b = oci.secrets.SecretsClient({"region": src_cfg.get("region", "eu-frankfurt-1")}, signer=signer) \
            .get_secret_bundle(src_cfg["secret"]).data
        dsn, user, pwd = src_cfg["dsn"], src_cfg["user"], base64.b64decode(b.secret_bundle_content.content).decode()
    else:
        die(f"unknown login kind {src_cfg['login']}")
    import dbident
    with OracleSource(dsn, user, pwd, expect_db=src_cfg["expect_db"], call_timeout_s=timeout_s) as src:
        pwd = None
        dbident.tag(src.conn, "vm_extract")
        if not src.read_only_txn:
            die("source session is not READ ONLY")
        c = src.conn.cursor()
        c.arraysize = arraysize
        c.execute(sql)
        yield [d[0] for d in c.description]
        while True:
            b = c.fetchmany()
            if not b:
                return
            yield b


def read_env(path):
    """KEY=VALUE lines (export and quotes allowed), like the CRM client's crm_mssql.env."""
    env = {}
    for line in open(path):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.replace("export ", "").strip()] = v.strip().strip("'\"")
    return env


def mssql_fetch(src_cfg, sql, spec, arraysize=5000, timeout_s=3600):
    """SQL Server source (python-tds). src_cfg (no secrets):
      {"login": "mssql_env", "env_file": "/etc/edp/mssql/callcenter_db.env", "env_prefix": "", "expect_db": "callcenter_db"}
    The env file holds <prefix>USER and <prefix>PASSWORD, optionally <prefix>HOST, <prefix>PORT, <prefix>DATABASE;
    without them host:port and database come from the source context row (HOST, LOCATION), as Spark uses them.
    ApplicationIntent=ReadOnly; only the SELECT that build_plan generated is sent."""
    if not sql.startswith("SELECT ") or ";" in sql:
        die("refusing to send anything but one generated SELECT to the source")
    try:
        import pytds
    except ImportError:                       # vendored copy next to the tool (pip install --target vendor)
        sys.path.insert(0, os.path.join(HERE, "vendor"))
        import pytds
    if src_cfg.get("login") != "mssql_env":
        die(f"unknown SQL Server login kind {src_cfg.get('login')}")
    p = src_cfg.get("env_prefix", "")
    env = read_env(src_cfg["env_file"])
    ctx_host, _, ctx_port = str(spec.get("host") or "").partition(":")
    host = env.get(p + "HOST") or ctx_host
    port = int(env.get(p + "PORT") or ctx_port or 1433)
    database = env.get(p + "DATABASE") or spec.get("location")
    if not (host and database and env.get(p + "USER") and env.get(p + "PASSWORD")):
        die(f"{src_cfg['env_file']}: needs {p}USER and {p}PASSWORD (and host/database from env or context)")
    conn = pytds.connect(server=host, port=port, database=database, user=env[p + "USER"], password=env[p + "PASSWORD"],
                         appname="edp_tools", readonly=True, login_timeout=30, timeout=timeout_s, autocommit=True)
    env = None
    try:
        c = conn.cursor()
        c.execute("SELECT DB_NAME()")
        db = c.fetchone()[0]
        if src_cfg.get("expect_db") and str(db).upper() != src_cfg["expect_db"].upper():
            die(f"connected to database {db}, expected {src_cfg['expect_db']}")
        c.execute(sql)
        yield [d[0] for d in c.description]
        while True:
            b = c.fetchmany(arraysize)
            if not b:
                return
            yield [list(r) for r in b]
    finally:
        conn.close()


def json_fetch(path):
    """Tests: {"cols": [...], "rows": [[...], ...]} with timestamps as 'YYYY-MM-DD HH:MM:SS[.ffffff]' strings."""
    d = json.load(open(path))
    yield d["cols"]
    ts = set(d.get("timestamp_cols", []))
    yield [[datetime.fromisoformat(v) if c in ts and v is not None else
            (Decimal(v) if c in d.get("decimal_cols", []) and v is not None else v) for c, v in zip(d["cols"], r)]
           for r in d["rows"]]


# ---------------------------------------------------------------------------------------------------------- extract
def extract(a, store, fetch, s, run_id):
    spec = json.load(open(a.spec))
    tpl = template(store, a.raw_bucket, a.delta_folder, a.template_slice)
    plan = build_plan(spec, tpl, a.where)
    s.update({"template": tpl["name"], "sql": plan["sql"], "md5_cols": len(plan["md5_cols"])})
    log(f"template {tpl['name']}; {len(plan['fields'])} columns, {len(plan['md5_cols'])} hashed")
    log("SQL: " + plan["sql"][:300] + ("..." if len(plan["sql"]) > 300 else ""))
    target = f"{a.delta_folder}load_dt={a.slice}/" if a.live else f"{a.out_prefix}load_dt={a.slice}/"
    s["target"] = "raw (direct)" if a.direct and a.live else ("delta" if a.live else "scratch")
    tbucket = a.raw_bucket if a.live else a.out_bucket
    if store.list(tbucket, target):
        die(f"{tbucket}/{target} is not empty")
    if a.plan_only:
        return
    legacy = any(k in tpl["kv"] for k in vr.LEGACY_KEYS)
    fields = plan["fields"]
    # every column OPTIONAL as Spark writes source columns; the ETL columns keep the template's flag (Spark writes them
    # REQUIRED for SQL Server sources: literals); they are always filled
    wschema = pa.schema([f if f.name in (ETL_NAME, ETL_TIME) else f.with_nullable(True) for f in fields],
                        metadata=tpl["kv"])
    ts_cols = [f.name for f in fields if pa.types.is_timestamp(f.type)]
    int96 = any(tpl["phys"].get(c) == "INT96" for c in ts_cols)
    # Spark (non-legacy parquet) stores decimal(p<=18) as INT32/INT64; pyarrow's default is FIXED_LEN_BYTE_ARRAY
    dec_int = dec_as_int(fields, tpl["phys"])
    scale = {f.name: f.type.scale for f in fields if pa.types.is_decimal(f.type)}
    etl_name, etl_time = f"vmbf-extract-{run_id}", vr.now_local().strftime("%Y-%m-%d %H:%M:%S")
    os.makedirs(os.path.join(a.work_dir, run_id), exist_ok=True)
    fname = f"part-00000-vmbf-{run_id}-c000.{tpl['comp'].lower()}.parquet"
    local = os.path.join(a.work_dir, run_id, fname)
    t0, n, n_pre = time.time(), 0, 0
    it = fetch(plan["sql"])
    cols = [c.upper() for c in next(it)]
    if cols != [c.upper() for c in plan["src"]]:
        die(f"source returned columns {cols}, expected {plan['src']}")
    pos = {c: i for i, c in enumerate(plan["src"])}
    md5_idx = [pos[c] for c in plan["md5_cols"]]
    with pq.ParquetWriter(local, wschema, store_schema=False, compression=tpl["comp"].lower(),
                          use_deprecated_int96_timestamps=int96, write_statistics=True,
                          **({"store_decimal_as_integer": True} if dec_int else {})) as w:
        for batch in it:
            data = {c: [r[pos[c]] for r in batch] for c in plan["src"]}
            if plan["spark_hash"]:           # 2.x: Spark md5 string; 1.0.0: the RAW(16) Oracle returned
                data[HASH] = [row_hash(spark_str(r[i], scale.get(plan["src"][i])) for i in md5_idx) for r in batch]
            data[ETL_NAME] = [etl_name] * len(batch)
            data[ETL_TIME] = [etl_time] * len(batch)
            t = pa.table({f.name: pa.array([conv(v, f.type) for v in data[f.name]], type=f.type) for f in wschema},
                         schema=wschema)
            for c in ts_cols:
                n_pre += sum(1 for v in data[c] if v is not None and v.year < 1583)
            if legacy:
                t = vr.rebase_table(t, ts_cols).cast(wschema)
            w.write_table(t)
            n += len(batch)
        if tpl["kv"]:
            w.add_key_value_metadata({k.decode(): v.decode() for k, v in tpl["kv"].items()})
    chk = pq.ParquetFile(local, coerce_int96_timestamp_unit="us")
    probs = [c for c in tpl["phys"] if chk.schema.column(chk.schema_arrow.get_field_index(c)).physical_type
             != tpl["phys"][c]] if n else []
    if probs:
        die(f"physical types differ from the template: {probs}")
    if dict(chk.metadata.metadata or {}) != tpl["kv"]:
        die("footer key-values differ from the template")
    s.update({"rows": n, "pre1582_values": n_pre, "rebase": "legacy" if legacy else "none",
              "local_file_bytes": os.path.getsize(local), "read_write_s": round(time.time() - t0, 1)})
    log(f"{n:,} rows read and written ({s['local_file_bytes']:,} bytes), pre-1582 timestamps {n_pre}, "
        f"rebase {s['rebase']}")
    if a.live and not a.confirm:
        os.remove(local); os.rmdir(os.path.dirname(local))
        log("live without --confirm: nothing uploaded")
        return
    if store.list(tbucket, target):
        die(f"{tbucket}/{target} was filled during the run")
    if n:
        (store.put_new if a.live else store.put_file)(tbucket, target + fname, local)
    store.put_bytes(tbucket, target + "_SUCCESS", b"")
    os.remove(local); os.rmdir(os.path.dirname(local))
    s["out"] = f"{tbucket}/{target}{fname if n else ''}"
    log(f"committed {s['out']}")


def spec_mode(a, s):
    import adw
    db = adw.OracleDb(a.adw_dsn, a.adw_user, a.adw_password_file, a.adw_config_dir, a.adw_wallet_password_file)
    with db.c.cursor() as cur:
        cur.execute(SPEC_SQL.format(o=a.audit_owner), t=a.source_table_id)
        rows = cur.fetchall()
        cur.execute(SPEC_CTX_SQL.format(o=a.audit_owner), t=a.source_table_id)
        ctx = cur.fetchone()
    if not rows:
        die(f"no DDL audit rows for TABLE_ID {a.source_table_id}")
    names = [r[2] for r in rows]
    if len(set(names)) != len(names):
        die(f"TABLE_ID {a.source_table_id}: duplicate active DDL columns {sorted({n for n in names if names.count(n) > 1})}")
    if not ctx or ctx[0] not in (ORACLE, MSSQL):
        die(f"TABLE_ID {a.source_table_id}: source FORMAT {ctx and ctx[0]} is neither Oracle nor SQL Server")
    spec = {"table_id": a.source_table_id, "owner": rows[0][0], "table": rows[0][1], "format": ctx[0],
            "host": ctx[1], "location": ctx[2], "cols": [[r[2], r[3], r[4]] for r in rows]}
    json.dump(spec, open(a.spec, "w"), indent=1)
    s.update({"owner": spec["owner"], "table": spec["table"], "ddl_cols": len(rows),
              "format": "sqlserver" if ctx[0] == MSSQL else "oracle"})
    log(f"spec {a.spec}: {spec['owner']}.{spec['table']}, {len(rows)} columns")


def parse(argv):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["spec", "extract"])
    ap.add_argument("--spec", required=True, help="spec.json (written by `spec`, read by `extract`)")
    ap.add_argument("--source-table-id", type=int, help="spec: TABLE_ID of the source context row (e.g. CORE.<T>)")
    ap.add_argument("--adw-dsn"); ap.add_argument("--adw-user"); ap.add_argument("--adw-password-file")
    ap.add_argument("--adw-config-dir"); ap.add_argument("--adw-wallet-password-file")
    ap.add_argument("--audit-owner", default="ETLUSER")
    ap.add_argument("--store", default="oci")
    ap.add_argument("--source", required=False,
                    help="source login entry as a JSON file (see oracle_fetch; no secrets) or json:<rows file> (tests)")
    ap.add_argument("--raw-bucket", default="prod")
    ap.add_argument("--delta-folder", help="raw/app/<domain>/<table>_delta/ (template; target with --live)")
    ap.add_argument("--direct", action="store_true",
                    help="--delta-folder is the RAW folder itself: tables without a _DELTA row (SQL Server sources), "
                         "where Spark writes the RAW slice directly")
    ap.add_argument("--template-slice", help="delta slice to copy the layout from (default: newest)")
    ap.add_argument("--where", help="SQL filter for the reload window, e.g. \"LAST_UPDATE_DATE >= DATE '2026-09-01'\"")
    ap.add_argument("--slice", default=datetime.now(vr.LOCAL).strftime("%Y-%m-%d-%H-%M-%S"),
                    help="load_dt of the new slice (default: now, local)")
    ap.add_argument("--out-bucket", default="edp-dbt-airflow-prd"); ap.add_argument("--out-prefix")
    ap.add_argument("--live", action="store_true", help="write the slice into --delta-folder of --raw-bucket")
    ap.add_argument("--confirm", action="store_true", help="with --live: really upload")
    ap.add_argument("--plan-only", action="store_true", help="print the SQL and checks, read nothing from the source")
    ap.add_argument("--work-dir", default="/var/tmp/vmbf")
    ap.add_argument("--max-rss-gb", type=float, default=6)
    a = ap.parse_args(argv)
    if a.mode == "spec" and not (a.source_table_id and a.adw_dsn and a.adw_user and a.adw_password_file):
        ap.error("spec needs --source-table-id and the --adw-* options")
    if a.mode == "extract":
        if not a.delta_folder or not a.delta_folder.endswith("/"):
            ap.error("--delta-folder must end with /")
        if a.direct == a.delta_folder.endswith("_delta/"):
            ap.error("--delta-folder must end with _delta/, or be a RAW folder (not *_delta/) with --direct")
        if not a.live and not a.out_prefix:
            ap.error("scratch output needs --out-prefix (or --live)")
        if a.live and a.out_prefix:
            ap.error("--live writes into --delta-folder; drop --out-prefix")
    return a


def main(argv=None):
    a = parse(argv)
    run_id = f"{datetime.now(vr.LOCAL):%Y%m%dT%H%M%S}-{os.urandom(3).hex()}"
    os.makedirs(a.work_dir, exist_ok=True)
    vr.rss_watchdog(a.max_rss_gb)
    s = {"run_id": run_id, "mode": a.mode, "slice": a.slice, "live": a.live, "confirm": a.confirm}
    try:
        if a.mode == "spec":
            spec_mode(a, s)
        else:
            store = make_store(a.store)
            if not a.source:
                die("extract needs --source")
            if a.source.startswith("json:"):
                fetch = lambda sql: json_fetch(a.source[5:])  # noqa: E731
            else:
                cfg = json.load(open(a.source))
                spec = json.load(open(a.spec))
                if cfg.get("login") == "json_rows":
                    fetch = lambda sql: json_fetch(cfg["path"])  # noqa: E731
                elif spec.get("format", ORACLE) == MSSQL:
                    fetch = lambda sql: mssql_fetch(cfg, sql, spec)  # noqa: E731
                else:
                    fetch = lambda sql: oracle_fetch(cfg, sql)  # noqa: E731
            extract(a, store, fetch, s, run_id)
    except vr.Refused as e:
        s["refused"] = str(e)
        log("REFUSED: " + str(e))
        print("VMBF_EXTRACT " + json.dumps(s, default=str))
        raise SystemExit(2)
    print("VMBF_EXTRACT " + json.dumps({k: s.get(k) for k in ("run_id", "mode", "slice", "rows", "pre1582_values",
                                                              "rebase", "target", "out", "refused")}, default=str))
    return s


if __name__ == "__main__":
    main()
