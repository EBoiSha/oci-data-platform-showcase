"""Source readiness probe of the project pipelines (see edp_project_logic.SourceReady).

Run as a script with the Python of /opt/realtime (python-oracledb + Oracle client, thick mode, as the key count test):

    python edp_source_probe.py <spec.json> <out.json>

spec.json: {"system": "CORE", "table": "OWNER.TABLE", "day_column": ..., "write_columns": [...],
            "user", "dsn", "client_lib", "config_dir" (optional; CORE without them: the read-only CORE standby login of
            /opt/realtime/.env), "call_timeout_s"}
The password comes from the environment (SRC_PROBE_PASSWORD), never from a file.
Read-only: one READ ONLY transaction, one SELECT. Writes out.json: {"db", "rows", "max_day", "last_write", "source_now"}
(times as ISO strings in the source's clock).

Without arguments it does nothing (the install step imports every file of the folder with python <file>).
"""
from __future__ import annotations

import json
import os
import re
import sys

_NAME = re.compile(r"^[A-Z][A-Z0-9_$#]{0,127}$")
_EPOCH = "DATE '1900-01-01'"


def _ident(name: str) -> str:
    if not _NAME.match(name or ""):
        raise ValueError(f"not a plain Oracle identifier: {name!r}")
    return name


def probe_sql(table: str, day_column: str, write_columns) -> str:
    """One SELECT: row count, newest business day, newest write time, the source's clock."""
    owner, _, name = table.upper().partition(".")
    if not name:
        raise ValueError(f"table must be OWNER.TABLE: {table!r}")
    src = f"{_ident(owner)}.{_ident(name)}"
    day = _ident(day_column.upper())
    cols = [_ident(c.upper()) for c in write_columns]
    if cols:
        newest = "GREATEST(" + ", ".join(f"NVL(MAX({c}), {_EPOCH})" for c in cols) + ")" if len(cols) > 1 \
            else f"MAX({cols[0]})"
    else:
        newest = "CAST(NULL AS DATE)"
    return f"SELECT COUNT(*), MAX({day}), {newest}, SYSDATE FROM {src}"


def _env_file(path: str) -> dict:
    out = {}
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            out[key.removeprefix("export ").strip()] = val.strip().strip('"').strip("'")
    return out


def _iso(v):
    return v.isoformat(sep=" ") if v is not None else None


def _main(spec_path: str, out_path: str) -> int:
    import oracledb

    spec = json.load(open(spec_path))
    sql = probe_sql(spec["table"], spec["day_column"], spec.get("write_columns") or [])
    user, dsn, pw = spec.get("user"), spec.get("dsn"), os.environ.pop("SRC_PROBE_PASSWORD", None)
    lib, cfg = spec.get("client_lib"), spec.get("config_dir")
    if spec["system"] == "CORE" and not pw:
        env = _env_file("/opt/realtime/.env")
        user, dsn, pw = env["EDP_RT_USER"], env["EDP_RT_DSN"], env["EDP_RT_PASSWORD"]
        lib = lib or env.get("EDP_RT_ORACLE_CLIENT_LIB") or os.environ.get("EDP_RT_ORACLE_CLIENT_LIB")
        cfg = cfg or env.get("EDP_RT_ORACLE_CONFIG_DIR") or os.environ.get("EDP_RT_ORACLE_CONFIG_DIR")
    if not (user and dsn and pw):
        raise SystemExit(f"no login for {spec['system']}")
    oracledb.init_oracle_client(lib_dir=lib or None, config_dir=cfg or None)
    with oracledb.connect(user=user, password=pw, dsn=dsn) as db:
        db.module, db.action, db.client_identifier = "edp_project", "source_probe", "edp_project"
        db.call_timeout = int(spec.get("call_timeout_s", 600)) * 1000
        cur = db.cursor()
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute("SELECT SYS_CONTEXT('USERENV', 'DB_NAME') FROM dual")
        name = cur.fetchone()[0]
        cur.execute(sql)
        rows, max_day, last_write, now = cur.fetchone()
    if last_write is not None and last_write.year == 1900:
        last_write = None
    res = {"db": name, "rows": int(rows), "max_day": _iso(max_day), "last_write": _iso(last_write),
           "source_now": _iso(now), "sql": sql}
    with open(out_path, "w") as fh:
        json.dump(res, fh)
    print(json.dumps(res))
    return 0


if __name__ == "__main__" and len(sys.argv) == 3:
    sys.exit(_main(sys.argv[1], sys.argv[2]))
