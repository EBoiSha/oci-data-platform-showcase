"""Manual reload of RAW tables from their Oracle or SQL Server source with a WHERE window, without Spark (PROD only).

Runs vm_reload.py of batch-runner (tools/vm_backfill, installed to /opt/vm_backfill by
infra/prod/vm_reload/install_vm_backfill.sh) as the airflow user on the VM, with the Python of /opt/realtime
(pyarrow, oci, python-oracledb, edp_realtime = the source logins). Nothing is hard-coded per table: vm_reload.py
looks every name up in ETLUSER.EDP_JOB_REGISTRY (RAW, _DELTA and source rows) and EDP_COLUMN_REGISTRY.

Trigger with parameters (no schedule, one run at a time):
    tables  RAW table names: TABLE, SCHEMA.TABLE or PROJECT.SCHEMA.TABLE (one or more)
    where   SQL condition on the source table (required: without a window, rows unchanged since a 1.0.0 seed come back
            as new; for a full read of a snapshot table write 1=1). Oracle SQL, or T-SQL for SQL Server sources
    mode    scratch (default): extract + count new rows vs RAW into the scratch bucket, nothing in raw/
            live: new _DELTA slice + RAW slice (create-only), audit row, external table sync
            live_delta_only: only the new _DELTA slice
    slice   load_dt of the new slices (default: now, local)

    resolve  vm_reload.py --resolve-only: fails when a name does not resolve (nothing read from the source)
    reload   the reload; fails when any table is not OK (the per-table summary is the task's return value)

Logins: ADW as ETLUSER through the Airflow connection edp_prd_etluser (Oracle; Extra dsn, config_dir,
wallet_location, wallet_password like edp_prd_airflow); the password goes into a 0600 file in a private temp folder
that is deleted after the task. Source logins: vm_reload's config "sources" below (no secrets; CORE = the real-time
pipeline's read-only login in /opt/realtime/.env; ERPDB = EDPUSER with the password from an OCI Vault secret, read
via the instance principal). Object Storage: the VM's instance principal (dg-example-vms).
Re-running the same live reload writes a second slice with only the rows RAW does not have yet (RAW de-dup by hash).

SQL Server sources (CRM_DB, PHONE_DB, callcenter_db; ingestion 2.0.1) have no _DELTA: like Spark, the reload writes the RAW
slice itself. scratch = a copy in the scratch bucket (nothing to compare: no hash); live = RAW slice (create-only),
audit row, external table sync; live_delta_only is refused. Their logins: one env file per database,
/etc/edp/mssql/<LOCATION>.env (root:airflow 0640) with MSSQL_USER and MSSQL_PASSWORD (optionally MSSQL_HOST,
MSSQL_PORT, MSSQL_DATABASE; default HOST and LOCATION of the source context row). python-tds comes from
/opt/vm_backfill/vendor (install_vm_backfill.sh). A database without its env file fails with a clear message.
"""
from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import tempfile
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, BaseHook, Param
from airflow.sdk.exceptions import AirflowFailException

log = logging.getLogger(__name__)

ADW_CONN_ID = "edp_prd_etluser"
DB_NAME = "EXAMPLEDB_EDPPROD"
TOOL = "/opt/vm_backfill"
RT_PYTHON = "/opt/realtime/.venv/bin/python"
RT_CLIENT_ENV = "/opt/realtime/client.env"
MODES = ("scratch", "live", "live_delta_only")
OK_STATUS = ("OK", "DELTA WRITTEN (RAW skipped)")
_NAME = re.compile(r"^[A-Za-z0-9_$#:]+(\.[A-Za-z0-9_$#]+){0,2}$")
_SLICE = re.compile(r"^\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2}$")

# SQL Server databases (context LOCATION of the source rows) and where their login env files are
MSSQL_DATABASES = ("CRM_DB", "PHONE_DB", "callcenter_db")
MSSQL_ENV_DIR = "/etc/edp/mssql"

# ERP (context LOCATION ERPDB): read-only EDPUSER login, password from the OCI Vault secret via instance principal
# (vm_extract "vault" login; same secret as the key-count test's ERP connection). Only the secret OCID is here.
ERP_SOURCE = {"login": "vault", "dsn": "10.0.0.11:1521/ERPDB", "user": "EDPUSER",
              "secret": "ocid1.vaultsecret.oc1.eu-frankfurt-1.exampleuniqueid",
              "expect_db": "ERPDB"}

# vm_reload.py's config without the ADW login (added per run from the connection). Key of "sources" = LOCATION of
# the source row in EDP_JOB_REGISTRY.
BASE_CONFIG = {
    "audit_owner": "ETLUSER",
    "scratch_bucket": "edp-dbt-airflow-prd",
    "scratch_prefix": "vm_reload/",
    "work_dir": "/var/tmp/vm_reload",
    "run_dir": "/tmp",
    "source_runner": {   # the task already runs as airflow, the owner of the source logins: no sudo
        "prefix": ["bash", "-c"],
        "python": RT_PYTHON,
        "shell_template": "set -a; . " + RT_CLIENT_ENV + "; set +a; cd /tmp; {python} {args}",
    },
    "sources": {
        "core-standby.acme.example": {"login": "realtime_env", "env_file": "/opt/realtime/.env", "expect_db": "CORE"},
        "ERPDB": ERP_SOURCE,
        **{db: {"login": "mssql_env", "env_file": f"{MSSQL_ENV_DIR}/{db}.env", "env_prefix": "MSSQL_", "expect_db": db}
           for db in MSSQL_DATABASES},
    },
}


def check_params(params: dict) -> tuple[list[str], str, str, str | None]:
    """(tables, where, mode, slice) or AirflowFailException; pure (unit-tested)."""
    tables = params.get("tables") or []
    if isinstance(tables, str):
        tables = tables.replace(",", " ").split()
    tables = [t.strip() for t in tables if t and t.strip()]
    if not tables:
        raise AirflowFailException("tables: give at least one RAW table name")
    bad = [t for t in tables if not _NAME.match(t)]
    if bad:
        raise AirflowFailException(f"tables: not a table name: {bad}")
    where = (params.get("where") or "").strip()
    if not where:
        raise AirflowFailException("where: required (write 1=1 for a full read of a snapshot table)")
    if ";" in where:
        raise AirflowFailException("where: one SQL condition, no ';'")
    mode = params.get("mode") or "scratch"
    if mode not in MODES:
        raise AirflowFailException(f"mode: {mode!r} not in {MODES}")
    slc = (params.get("slice") or "").strip() or None
    if slc and not _SLICE.match(slc):
        raise AirflowFailException("slice: YYYY-MM-DD-HH-MI-SS")
    return tables, where, mode, slc


def reload_args(tables, where, mode, slc, config_path, resolve_only=False) -> list[str]:
    """vm_reload.py command line (a list: no shell, the WHERE text is passed as one argument)."""
    cmd = [RT_PYTHON, "-I", os.path.join(TOOL, "vm_reload.py"), *tables, "--where", where, "--config", config_path]
    if resolve_only:
        return cmd + ["--resolve-only"]
    if mode in ("live", "live_delta_only"):
        cmd += ["--live", "--confirm"]
    if mode == "live_delta_only":
        cmd += ["--no-raw"]
    if slc:
        cmd += ["--slice", slc]
    return cmd


def summary_of(output: str) -> list[dict]:
    """The VMBF_RELOAD [...] line vm_reload.py prints last, with each table's detail from its TABLE {...} line."""
    lines = output.splitlines()
    last = [x for x in lines if x.startswith("VMBF_RELOAD ")]
    if not last:
        raise AirflowFailException("vm_reload.py printed no VMBF_RELOAD summary: see the log")
    detail = {}
    for x in lines:
        if x.startswith("TABLE "):
            t = json.loads(x.split(" ", 1)[1])
            detail[t.get("table")] = t.get("detail")
    return [{**s, "detail": s.get("detail") or detail.get(s.get("table"))}
            for s in json.loads(last[-1].split(" ", 1)[1])]


def problems_of(summary: list[dict], resolve_only=False) -> list[str]:
    if resolve_only:
        return [f"{s.get('table')}: {s.get('status')} {s.get('detail') or ''}" for s in summary]
    return [f"{s.get('table')}: {s.get('status')} {s.get('detail') or ''}" for s in summary
            if s.get("status") not in OK_STATUS]


def _run(params: dict, resolve_only: bool) -> list[dict]:
    tables, where, mode, slc = check_params(params)
    conn = BaseHook.get_connection(ADW_CONN_ID)
    extra = conn.extra_dejson
    with tempfile.TemporaryDirectory(prefix="vm_reload_cfg_") as tmp:   # 0700, removed with everything in it
        pw, wpw, cfgf = (os.path.join(tmp, n) for n in ("adw.pw", "wallet.pw", "vmbf_config.json"))
        for path, value in ((pw, conn.password), (wpw, extra["wallet_password"])):
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w") as fh:
                fh.write(value)
        cfg = {**BASE_CONFIG, "adw": {"dsn": extra["dsn"], "user": conn.login, "password_file": pw,
                                       "config_dir": extra["config_dir"], "wallet_password_file": wpw}}
        with open(cfgf, "w") as fh:
            json.dump(cfg, fh)
        os.makedirs(BASE_CONFIG["work_dir"], exist_ok=True)
        cmd = reload_args(tables, where, mode, slc, cfgf, resolve_only)
        log.info("tables %s, mode %s, slice %s, where: %s", tables, mode, slc or "now", where)
        env = {**os.environ, "PYTHONUNBUFFERED": "1"}
        out = []
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
                              cwd=tmp) as proc:
            for line in proc.stdout:
                out.append(line)
                log.info(line.rstrip())
            rc = proc.wait()
    summary = summary_of("".join(out))
    problems = problems_of(summary, resolve_only)
    if rc or problems:
        raise AirflowFailException(f"vm_reload.py rc={rc}: {problems or 'see the log'}")
    return summary


def resolve(params=None, **_) -> list[dict]:
    return _run(params, resolve_only=True)


def reload(params=None, **_) -> list[dict]:
    return _run(params, resolve_only=False)


with DAG(
    dag_id="edp_vm_reload",
    description="Manual: reload RAW tables from the Oracle/SQL Server source with a WHERE window (vm_reload.py, no Spark)",
    start_date=pendulum.datetime(2026, 12, 1, tz="Etc/GMT-1"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 0},
    params={
        "tables": Param(["RAW_APP_CORE.EXAMPLE_TABLE"], type="array", items={"type": "string"}, minItems=1,
                        description="RAW table names (TABLE, SCHEMA.TABLE or PROJECT.SCHEMA.TABLE), one per line"),
        "where": Param("", type="string", minLength=1,
                       description="SQL condition on the source table, e.g. LAST_UPDATE_DATE >= DATE '2026-12-01' "
                                   "(SQL Server: T-SQL, e.g. ModifiedOn >= '2026-12-01')"),
        "mode": Param("scratch", type="string", enum=list(MODES),
                      description="scratch = count only; live = _DELTA + RAW slice; live_delta_only = _DELTA only"),
        "slice": Param(None, type=["null", "string"], description="load_dt of the new slices, default now (local)"),
    },
    render_template_as_native_obj=True,
    tags=["edp", "manual", "reload"],
    doc_md=__doc__,
) as dag:
    resolve_t = PythonOperator(task_id="resolve", python_callable=resolve, execution_timeout=timedelta(minutes=10))
    reload_t = PythonOperator(task_id="reload", python_callable=reload, execution_timeout=timedelta(hours=8))
    resolve_t >> reload_t
