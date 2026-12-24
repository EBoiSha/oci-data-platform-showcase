"""Reads the dashboard store (ADMIN.EDPMON_* tables and views, granted to role EDPMON_READ) into the data shape the
renderer takes: the same dict as a data.json file, so --db and --from-json render the same page.

Connection: python-oracledb thin mode with the instance wallet, settings from the environment
(/opt/edpmon/.env, written by adw/edpmon_ro_cloudshell.sh, never by this code):
  EDPMON_DB_USER, EDPMON_DB_PASSWORD, EDPMON_DB_DSN (TNS alias of the wallet, e.g. edpprod_low),
  EDPMON_WALLET_DIR, EDPMON_WALLET_PASSWORD
Every statement is a SELECT; the user has no other privilege.
"""
import datetime as dt
import decimal
import os

NIGHTS_TREND = 35     # nights read for the 30-night trends
DETAIL_NIGHTS = 7     # nights with groups / parts / items (the night picker)
DWHM_DAYS = 30

Q = {
    "nights": f"""
        select n.*, to_char(n.last_load_end, 'HH24:MI') last_load_hhmi
          from admin.edpmon_night n
         where n.night >= (select max(night) from admin.edpmon_night) - {NIGHTS_TREND}
         order by n.night""",
    "groups": f"""
        select * from admin.edpmon_night_group
         where night > (select max(night) from admin.edpmon_night) - {DETAIL_NIGHTS}""",
    "parts": f"""
        select * from admin.edpmon_night_part
         where night > (select max(night) from admin.edpmon_night) - {DETAIL_NIGHTS}""",
    "items": f"""
        select * from admin.edpmon_night_item
         where night > (select max(night) from admin.edpmon_night) - {DETAIL_NIGHTS}""",
    "blocking_now": "select * from admin.edpmon_blocking_now",
    "dwh_targets": f"""
        select dwh_day, target, script_ids, batch_number, outcome, ok_minutes, merged_rows,
               first_start_utc, loaded_at_utc, why
          from admin.edpmon_dwh_target_day
         where dwh_day >= (select max(dwh_day) from admin.edpmon_dwh_target_day) - {NIGHTS_TREND}""",
    "dwh_days": f"""
        select * from admin.edpmon_dwh_day
         where dwh_day >= (select max(dwh_day) from admin.edpmon_dwh_day) - {NIGHTS_TREND}""",
    "settings": "select name, value from admin.edpmon_setting",
    "capture": """
        select proc, started_at, ended_at, seconds, status, substr(error, 1, 300) error
          from admin.edpmon_capture_log
         where proc = 'CAPTURE'
         order by run_id desc fetch first 1 rows only""",
    "dwhm_daily_at": "select max(captured_at) ts from admin.edpmon_dwhm_day",
    "dwhm_jobs_at": "select max(captured_at) ts from admin.edpmon_dwhm_jobs",
    # DWHM (views over ADMIN-owned tables; times UTC)
    "dwhm.days": f"select * from admin.edpmon_dwhm_day_v where d >= trunc(sysdate) - {DWHM_DAYS}",
    "dwhm.codes": "select * from admin.edpmon_dwhm_code_v",
    "dwhm.pairs": "select * from admin.edpmon_dwhm_pair_v",
    "dwhm.open": "select * from admin.edpmon_dwhm_open_v",
    "dwhm.stats": f"""
        select d, run_ts, severity, code, owner, object_name, script_id, p_class, rows_before, rows_after, gb, minutes
          from admin.edpmon_dwhm_stats_v where d >= trunc(sysdate) - {DWHM_DAYS}""",
    "dwhm.slow": "select * from admin.edpmon_dwhm_slow_v where d >= trunc(sysdate) - 7",
    "dwhm.backlog": "select * from admin.edpmon_dwhm_backlog_v",
    "dwhm.report": "select * from admin.edpmon_dwhm_report_v",
    "dwhm.jobruns": f"select * from admin.edpmon_dwhm_jobrun where start_utc >= sysdate - {DWHM_DAYS}",
    "dwhm.jobs": "select * from admin.edpmon_dwhm_jobs",
    "dwhm.snapshot": """
        select * from admin.edpmon_dwhm_day where d = (select max(d) from admin.edpmon_dwhm_day)""",
    "dwhm.unreg": """
        select * from admin.edpmon_dwhm_unreg where d = (select max(d) from admin.edpmon_dwhm_unreg)""",
}

NUMBER_SETTINGS = ("green_pct", "red_pct", "part_warn_min", "part_kill_min", "commit_warn")
# Queries on store tables added after the first release (DB batch 3: step 10). Until that step has run, or after its
# rollback, the table does not exist: the page then renders without that section instead of not at all.
OPTIONAL = ("dwh_targets",)


def value(v):
    """DB value -> JSON-like value (as in data.json): ISO strings for dates and times, plain numbers."""
    if isinstance(v, (dt.datetime, dt.date)):
        return v.strftime("%Y-%m-%dT%H:%M:%S")
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    return v


def rows(cursor, sql):
    cursor.execute(sql)
    cols = [d[0].lower() for d in cursor.description]
    return [{c: value(v) for c, v in zip(cols, r) if v is not None} for r in cursor.fetchall()]


def num(text):
    f = float(text)
    return int(f) if f.is_integer() else f


def to_data(fetch):
    """Builds the renderer's data dict. fetch(name) -> list of row dicts (from the DB, or a test double)."""
    st = {r["name"].lower(): r["value"] for r in fetch("settings")}
    settings = {k: (num(v) if k in NUMBER_SETTINGS else v) for k, v in st.items()}
    settings.setdefault("target_last_end", "05:30")
    cap = (fetch("capture") or [{}])[0]
    meta = {
        "loads_captured_at": cap.get("started_at"),
        "dwhm_captured_at": (fetch("dwhm_jobs_at") or [{}])[0].get("ts"),
        "dwhm_daily_at": (fetch("dwhm_daily_at") or [{}])[0].get("ts"),
        "mode": None,
        "capture_log": {"ok": cap.get("status") in ("OK", "RUNNING"), "seconds": cap.get("seconds"),
                        "at": cap.get("started_at"), "error": cap.get("error")},
    }
    data = {"meta": meta, "settings": settings, "dwhm": {}}
    for name in ("nights", "groups", "parts", "items", "blocking_now", "dwh_days", "dwh_targets"):
        data[name] = fetch(name)
    for name in ("days", "codes", "pairs", "open", "stats", "slow", "backlog", "report", "jobruns", "jobs", "unreg"):
        data["dwhm"][name] = fetch("dwhm." + name)
    data["dwhm"]["snapshot"] = (fetch("dwhm.snapshot") or [{}])[0]
    return data


def fetch(cursor, name):
    """Rows of query `name`. An OPTIONAL query whose table does not exist (ORA-00942) gives no rows; any other error,
    and ORA-00942 on any other query, is raised."""
    try:
        return rows(cursor, Q[name])
    except Exception as e:        # oracledb.DatabaseError (oracledb is imported in connect() only)
        if name in OPTIONAL and "ORA-00942" in str(e):
            return []
        raise


def connect(env=os.environ):
    import oracledb   # thin mode: no Oracle client on the VM
    wallet = env["EDPMON_WALLET_DIR"]
    return oracledb.connect(user=env["EDPMON_DB_USER"], password=env["EDPMON_DB_PASSWORD"],
                            dsn=env["EDPMON_DB_DSN"], config_dir=wallet, wallet_location=wallet,
                            wallet_password=env.get("EDPMON_WALLET_PASSWORD"), tcp_connect_timeout=20)


def load(env=os.environ):
    with connect(env) as conn:
        cur = conn.cursor()
        cur.arraysize = 1000
        return to_data(lambda name: fetch(cur, name))
