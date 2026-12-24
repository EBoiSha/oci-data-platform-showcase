#!/usr/bin/env python3
"""vm_reload.py: reload one or more tables from their source with a WHERE condition, without a Spark pool.

    python vm_reload.py RAW_APP_CORE.PROJECT_OWNER RAW_APP_CORE.PROJECT_DETAILS \\
        --where "LAST_UPDATE_DATE >= DATE '2026-11-01'"                       # scratch (default): nothing in raw/
    python vm_reload.py RAW_APP_CORE.PROJECT_OWNER --where "..." --live --confirm  # new _delta slice + RAW slice

Nothing about a table is hard-coded: for each name (TABLE, SCHEMA.TABLE or PROJECT.SCHEMA.TABLE) the active rows of
ETLUSER.EDP_JOB_REGISTRY give the RAW row (bucket, folder, TABLE_ID, job name), the _DELTA row (folder) and the
Oracle or SQL Server source row (TABLE_ID, LOCATION); EDP_COLUMN_REGISTRY gives the source columns. The source login is
looked up by the source row's LOCATION in the config file (vmbf_config.json, no secrets: see vmbf_config.example.json).

SQL Server sources have no _DELTA row: Spark writes their RAW slice directly. Then step 3 writes the RAW slice itself
(live) or a scratch copy, step 4 is replaced by: live -> audit row RUNNING -> SUCCESS/ERROR for the RAW TABLE_ID
(watermark untouched: WATERMARK_VALUE stays NULL), external table sync, slice count; scratch -> nothing more.
The WHERE condition is then T-SQL (e.g. "ModifiedOn >= '2026-12-12'").

Per table, as ocarun on a dbt VM:
  1. resolve (ADW, read-only)            2. spec: source columns (vm_extract.py spec)
  3. extract as the source login's user (vm_extract.py extract): SELECT ... WHERE <condition>, hash like Spark 2.x,
     parquet like the newest delta slice -> scratch prefix, or with --live --confirm a NEW slice in the _DELTA folder
  4. RAW: scratch -> vm_raw_remake.py pilot on the scratch delta (how many rows are new vs RAW, written to scratch);
          live   -> vm_raw_remake.py live --db oracle --confirm (audit row, create-only RAW slice, external table sync)
Watermarks and context rows are never changed. A table that fails stops only itself; the summary lists every table.
"""
import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import vm_raw_remake as vr  # noqa: E402

# UPPER: SQL Server tables keep their mixed-case names (dbo.Item_Groups / RAW_APP_DBO.Item_Groups)
CTX_SQL = ("SELECT TABLE_ID, PROJECT_ID, SCHEMA_NAME, TABLE_NAME, TABLE_TYPE, HOST, LOCATION, FORMAT, PARTITION_NAME "
           "FROM {o}.EDP_JOB_REGISTRY WHERE UPPER(TABLE_NAME) IN (:t, :t || '_DELTA') AND IS_ACTIVE = 'Y'")
ORACLE = "oracle.jdbc.driver.OracleDriver"
MSSQL = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
SOURCE_FORMATS = (ORACLE, MSSQL)


def resolve(rows, name):
    """rows: active context rows for TABLE and TABLE_DELTA. name: TABLE, SCHEMA.TABLE or PROJECT.SCHEMA.TABLE."""
    parts = name.upper().split(".")
    table, schema, project = parts[-1], (parts[-2] if len(parts) > 1 else None), (parts[-3] if len(parts) > 2 else None)

    def pick(cands, what):
        if not cands:
            raise vr.Refused(f"{name}: no active {what} row (IS_ACTIVE='N' or a wrong name)")
        if len(cands) != 1:
            raise vr.Refused(f"{name}: {len(cands)} {what} rows "
                             f"{[(r['PROJECT_ID'], r['SCHEMA_NAME'], r['TABLE_ID']) for r in cands]}; name it as "
                             "PROJECT.SCHEMA.TABLE")
        return cands[0]
    # SCHEMA may be the RAW schema (RAW_APP_SRCF) or the source schema (SRCF).
    src_projects = {r["PROJECT_ID"] for r in rows if r["TABLE_NAME"].upper() == table and r["FORMAT"] in SOURCE_FORMATS
                    and (r["SCHEMA_NAME"] or "").upper() == schema}
    raw = pick([r for r in rows if r["TABLE_NAME"].upper() == table and (r["TABLE_TYPE"] or "").upper() == "INGESTION"
                and str(r["LOCATION"] or "").lstrip("/").startswith("raw/")
                and (not schema or (r["SCHEMA_NAME"] or "").upper() == schema or r["PROJECT_ID"] in src_projects)
                and (not project or r["PROJECT_ID"] == project)], "RAW")
    src = pick([r for r in rows if r["TABLE_NAME"].upper() == table and r["PROJECT_ID"] == raw["PROJECT_ID"]
                and r["FORMAT"] in SOURCE_FORMATS], "Oracle/SQL Server source")
    deltas = [r for r in rows if r["TABLE_NAME"].upper() == table + "_DELTA" and r["PROJECT_ID"] == raw["PROJECT_ID"]
              and (r["TABLE_TYPE"] or "").upper() == "INGESTION"]
    # SQL Server sources have no _DELTA (Spark writes the RAW slice directly); Oracle sources always go through one
    delta = None if src["FORMAT"] == MSSQL and not deltas else pick(deltas, "_DELTA")
    host = str(raw["HOST"])
    if not host.startswith("oci://") or "@" not in host:
        raise vr.Refused(f"{name}: RAW HOST {host} is not oci://<bucket>@<namespace>")
    out = {"name": name, "table": table, "job": f"{raw['PROJECT_ID']}.{raw['SCHEMA_NAME']}.{raw['TABLE_NAME']}",
           "raw_table_id": raw["TABLE_ID"], "bucket": host[6:].split("@")[0],
           "raw_folder": str(raw["LOCATION"]).lstrip("/").rstrip("/") + "/",
           "delta_folder": str(delta["LOCATION"]).lstrip("/").rstrip("/") + "/" if delta else None,
           "source_table_id": src["TABLE_ID"], "source_location": src["LOCATION"]}
    if delta is None:
        out.update({"direct": True, "raw_schema": raw["SCHEMA_NAME"]})
    return out


def adw_args(cfg):
    a = cfg["adw"]
    out = ["--adw-dsn", a["dsn"], "--adw-user", a["user"], "--adw-password-file", a["password_file"]]
    if a.get("config_dir"):
        out += ["--adw-config-dir", a["config_dir"]]
    if a.get("wallet_password_file"):
        out += ["--adw-wallet-password-file", a["wallet_password_file"]]
    return out


def run(cmd, log_path):
    with open(log_path, "a") as lf:
        lf.write("$ " + " ".join(shlex.quote(c) for c in cmd)[:500] + "\n")
        lf.flush()
        p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        lf.write(p.stdout)
    last = [l for l in p.stdout.splitlines() if l.startswith(("VMBF_EXTRACT ", "VMBF_RESULT "))]
    return p.returncode, (json.loads(last[-1].split(" ", 1)[1]) if last else {}), p.stdout


def reload_one(t, a, cfg, tool, run_dir, py, db=None):
    r = {"table": t["name"], "job": t["job"]}
    if t.get("direct") and a.live and a.no_raw:
        return {**r, "status": "REFUSED", "detail": "no _DELTA for this table: the reload writes the RAW slice itself; "
                                                    "use live without --no-raw"}
    d = os.path.join(run_dir, t["table"].lower())
    os.makedirs(os.path.join(d, "work"), exist_ok=True)
    os.chmod(d, 0o755); os.chmod(os.path.join(d, "work"), 0o777)
    log_path = os.path.join(run_dir, f"{t['table'].lower()}.log")
    spec = os.path.join(d, "spec.json")
    rc, _, out = run([py, "-I", os.path.join(HERE, "vm_extract.py"), "spec", "--spec", spec,
                      "--source-table-id", str(t["source_table_id"])] + adw_args(cfg), log_path)
    if rc:
        return {**r, "status": "FAILED spec", "detail": out.strip().splitlines()[-1][:300]}
    os.chmod(spec, 0o644)
    src = cfg["sources"].get(t["source_location"])
    if not src:
        return {**r, "status": "REFUSED", "detail": f"source {t['source_location']} not in the config 'sources'"}
    srcf = os.path.join(d, "source.json")
    json.dump(src, open(srcf, "w")); os.chmod(srcf, 0o644)
    x = [os.path.join(tool, "vm_extract.py"), "extract", "--spec", spec, "--source", srcf, "--store", a.store,
         "--raw-bucket", t["bucket"], "--delta-folder", t["delta_folder"] or t["raw_folder"], "--slice", a.slice,
         "--work-dir", os.path.join(d, "work")]
    x += ["--direct"] if t.get("direct") else []
    x += ["--where", a.where] if a.where else []
    x += ["--live", "--confirm"] if a.live else ["--out-bucket", cfg["scratch_bucket"],
                                                 "--out-prefix", f"{cfg['scratch_prefix']}{t['table'].lower()}/"]
    runner = cfg["source_runner"]           # how to run python as the source login's user
    cmd = runner["prefix"] + [runner["shell_template"].format(python=runner["python"],
                                                              args=" ".join(shlex.quote(v) for v in x))]
    if t.get("direct"):
        return direct_one(t, a, r, cmd, log_path, db)
    rc, res, out = run(cmd, log_path)
    r.update({"source_rows": res.get("rows"), "delta": res.get("out")})
    if rc or res.get("refused"):
        return {**r, "status": "FAILED extract", "detail": (res.get("refused") or out.strip().splitlines()[-1])[:300]}
    if not a.live:
        cmd = [py, "-I", os.path.join(HERE, "vm_raw_remake.py"), "pilot", "--store", a.store,
               "--raw-bucket", t["bucket"], "--raw-folder", t["raw_folder"],
               "--delta-bucket", cfg["scratch_bucket"], "--delta-folder", f"{cfg['scratch_prefix']}{t['table'].lower()}/",
               "--slice", a.slice, "--out-bucket", cfg["scratch_bucket"],
               "--out-prefix", f"{cfg['scratch_prefix']}{t['table'].lower()}_raw/", "--work-dir", cfg["work_dir"]]
    elif a.no_raw:
        return {**r, "status": "DELTA WRITTEN (RAW skipped)"}
    else:
        cmd = [py, "-I", os.path.join(HERE, "vm_raw_remake.py"), "live", "--store", a.store,
               "--raw-bucket", t["bucket"], "--raw-folder", t["raw_folder"], "--delta-folder", t["delta_folder"],
               "--slice", a.slice, "--job-name", t["job"], "--raw-table-id", str(t["raw_table_id"]),
               "--db", "oracle", "--work-dir", cfg["work_dir"], "--confirm"] + adw_args(cfg)
    rc, res, out = run(cmd, log_path)
    r.update({"new_vs_raw": res.get("written_rows"), "raw": res.get("out")})
    if rc or res.get("refused"):
        return {**r, "status": "FAILED raw", "detail": (res.get("refused") or out.strip().splitlines()[-1])[:300]}
    return {**r, "status": "OK"}


def direct_one(t, a, r, cmd, log_path, db):
    """No _DELTA (SQL Server source): the extract writes the RAW slice itself. Live: audit row RUNNING -> SUCCESS/ERROR
    on the RAW TABLE_ID like the Spark job (WATERMARK_VALUE NULL, so the watermark stays), then the external table
    sync (columns unchanged) and a count of the new slice."""
    if not a.live:
        rc, res, out = run(cmd, log_path)
        r.update({"source_rows": res.get("rows"), "raw": res.get("out")})
        if rc or res.get("refused"):
            return {**r, "status": "FAILED extract",
                    "detail": (res.get("refused") or out.strip().splitlines()[-1])[:300]}
        return {**r, "status": "OK", "detail": "no _DELTA: scratch copy of the RAW slice (nothing to compare)"}
    n_running = db.running(t["job"])
    if n_running:
        return {**r, "status": "REFUSED", "detail": f"{n_running} RUNNING audit row(s) for {t['job']}"}
    task_run_id = f"VMBF_{a.slice}-{os.urandom(3).hex()}:{t['raw_table_id']}"
    db.start(task_run_id, t["raw_table_id"], t["job"], vr.now_local())
    r["audit_task_run_id"] = task_run_id
    try:
        rc, res, out = run(cmd, log_path)
    except BaseException as e:
        db.end(task_run_id, vr.now_local(), "ERROR", None, None, f"{type(e).__name__}: {e}")
        raise
    r.update({"source_rows": res.get("rows"), "raw": res.get("out")})
    if rc or res.get("refused"):
        detail = (res.get("refused") or (out.strip().splitlines() or ["no output"])[-1])[:300]
        db.end(task_run_id, vr.now_local(), "ERROR", res.get("rows"), None, detail)
        return {**r, "status": "FAILED extract", "detail": detail}
    db.end(task_run_id, vr.now_local(), "SUCCESS", res.get("rows"), res.get("rows"), None)
    r["new_vs_raw"] = res.get("rows")
    try:
        db.sync(t["raw_schema"].upper(), t["table"])
        n = db.count_slice(t["raw_schema"].upper(), t["table"], a.slice)
    except Exception as e:      # the slice and audit row are in place; only the external table view is behind
        return {**r, "status": "OK", "detail": f"slice written; external table sync/count failed: {e}"[:300]}
    r["ext_table_slice_rows"] = n
    if n != res.get("rows"):
        return {**r, "status": "OK", "detail": f"external table shows {n} rows for the slice, written {res.get('rows')}"}
    return {**r, "status": "OK"}


def parse(argv):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("tables", nargs="+", help="TABLE, SCHEMA.TABLE or PROJECT.SCHEMA.TABLE (the RAW table)")
    ap.add_argument("--where", help="SQL condition on the source table, e.g. \"LAST_UPDATE_DATE >= DATE '2026-11-01'\" "
                                    "(T-SQL for SQL Server sources)")
    ap.add_argument("--live", action="store_true", help="write into raw/ (_DELTA + RAW slice); default: scratch only")
    ap.add_argument("--confirm", action="store_true", help="required with --live")
    ap.add_argument("--no-raw", action="store_true", help="--live: write only the _DELTA slice")
    ap.add_argument("--slice", default=datetime.now(vr.LOCAL).strftime("%Y-%m-%d-%H-%M-%S"),
                    help="load_dt of the new slices (default: now, local)")
    ap.add_argument("--config", default=os.path.join(HERE, "vmbf_config.json"))
    ap.add_argument("--store", default="oci")
    ap.add_argument("--resolve-only", action="store_true", help="print what each name resolves to, then stop")
    a = ap.parse_args(argv)
    if a.live and not a.confirm:
        ap.error("--live needs --confirm")
    if not a.where and not a.resolve_only:
        print("WARNING: no --where: the whole source table is read (rows unchanged since a 1.0.0 seed come back as new)")
    return a


def main(argv=None, db=None):
    a = parse(argv)
    cfg = json.load(open(a.config))
    if db is None:
        import adw
        ad = cfg["adw"]
        db = adw.OracleDb(ad["dsn"], ad["user"], ad["password_file"], ad.get("config_dir"),
                          ad.get("wallet_password_file"), cfg.get("audit_owner", "ETLUSER"))
        name, role = db.describe()
        if role != "PRIMARY":
            raise SystemExit(f"ADW {name} is {role}, not PRIMARY")
    resolved, summary = [], []
    for n in a.tables:
        with db.c.cursor() as cur:
            cur.execute(CTX_SQL.format(o=cfg.get("audit_owner", "ETLUSER")), t=n.upper().split(".")[-1])
            cols = [x[0] for x in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        try:
            resolved.append(resolve(rows, n))
        except vr.Refused as e:
            summary.append({"table": n, "status": "REFUSED", "detail": str(e)[:300]})
    for t in resolved:
        print("RESOLVED " + json.dumps(t, default=str))
    if a.resolve_only or not resolved:
        print("VMBF_RELOAD " + json.dumps(summary, default=str))
        return summary
    # a copy of the tool the source login's user can read (the install dir is private to ocarun)
    run_dir = tempfile.mkdtemp(prefix=f"vmbf_reload_{a.slice}_", dir=cfg.get("run_dir", "/tmp"))
    os.chmod(run_dir, 0o755)
    tool = os.path.join(run_dir, "tool")
    # copy, not copy2: copy2 also copies extended attributes (the SELinux label of the private install dir), which
    # keeps the copy unreadable for the source login's user
    shutil.copytree(HERE, tool, ignore=shutil.ignore_patterns("__pycache__", "*.json", "test_*"),
                    copy_function=shutil.copy)
    os.chmod(tool, 0o755)                  # copytree creates it with the caller's umask (027 under Run Command)
    for root, dirs, files in os.walk(tool):
        for x in dirs:
            os.chmod(os.path.join(root, x), 0o755)
        for x in files:
            os.chmod(os.path.join(root, x), 0o644)
    py = sys.executable
    try:
        for t in resolved:
            try:
                res = reload_one(t, a, cfg, tool, run_dir, py, db)
            except Exception as e:  # one table never stops the others
                res = {"table": t["name"], "status": "FAILED", "detail": f"{type(e).__name__}: {e}"[:300]}
            summary.append(res)
            print("TABLE " + json.dumps(res, default=str), flush=True)
    finally:
        shutil.rmtree(tool, ignore_errors=True)
        for t in resolved:                 # specs and source entries hold no secrets; logs stay for the operator
            shutil.rmtree(os.path.join(run_dir, t["table"].lower()), ignore_errors=True)
    print(f"logs: {run_dir}")
    print("VMBF_RELOAD " + json.dumps([{k: s.get(k) for k in ("table", "status", "source_rows", "new_vs_raw", "detail")}
                                       for s in summary], default=str))
    return summary


if __name__ == "__main__":
    main()
