"""Synthetic data set for a public demo of the status page (no database, no real data).

    python demo/make_sample_data.py > demo/sample_data.json
    python app/edpmon_render.py --from-json demo/sample_data.json --out demo/index.html

Dates are relative to today, so the rendered page always looks current.
"""
import datetime as dt
import json
import random

random.seed(7)
TODAY = dt.date.today()
DAYS = [(TODAY - dt.timedelta(days=i)).isoformat() for i in range(13, -1, -1)]   # oldest first
GROUPS = [("DAILY_00", "00:00", 180), ("DAILY_01", "01:00", 420), ("DAILY_02_B", "02:00", 260),
          ("DAILY_03", "03:00", 150), ("DAILY_04", "04:00", 310), ("DAILY_04_30", "04:30", 120)]
EXPECTED = sum(n for _, _, n in GROUPS) + 20


def night(d, i):
    missed = random.choice([0, 1, 2, 3, 5]) if i % 6 else random.choice([18, 40])
    eff = EXPECTED - missed
    pct = round(100 * eff / EXPECTED, 2)
    status = "GREEN" if pct >= 99.5 else "AMBER" if pct >= 97 else "RED"
    end = f"{d}T0{random.choice([4, 4, 5])}:{random.randint(10, 55):02d}:00"
    r = {"night": f"{d}T00:00:00", "state": "FINAL", "expected": EXPECTED, "no_audit": 2, "not_onboarded": 0,
         "batch_ok": eff - 1, "effective": eff, "auto_reloaded": random.randint(0, 3), "rerun": 0, "missed": missed,
         "commit_errors": random.randint(0, 4), "blocking": 0, "last_load_end": end, "last_load_hhmi": end[11:16],
         "end_0100": f"{d}T01:{random.randint(40, 59)}:00", "max_part_min": random.randint(60, 150),
         "effective_pct": pct, "status": status}
    if status != "GREEN":
        r["status_reason"] = f"effective {pct} % below target"
    return r


def main():
    nights = [night(d, i) for i, d in enumerate(DAYS)]
    groups, items = [], []
    for d in DAYS:
        for gid, hhmi, n in GROUPS:
            miss = random.choice([0, 0, 0, 1])
            h = int(hhmi[:2])
            groups.append({"night": f"{d}T00:00:00", "project_id": gid, "block_hhmi": hhmi, "expected": n,
                           "batch_ok": n - miss, "effective": n - miss, "missed": miss,
                           "first_start": f"{d}T{h:02d}:{random.randint(1, 9):02d}:00",
                           "last_end": f"{d}T{h:02d}:{random.randint(35, 59):02d}:00",
                           "max_part_min": random.randint(20, 80)})
    for i, d in enumerate(DAYS[-5:]):
        items.append({"night": f"{d}T00:00:00", "item_type": "MISSED", "project_id": "DAILY_01", "table_id": 101,
                      "table_name": "RAW_APP_CORE.CONTRACT_NOTES", "state": "MISSED", "error_type": "LOGIN",
                      "error_text": "ORA-01017: invalid credential or not authorized; logon denied",
                      "missed_streak": i + 1})
    items.append({"night": f"{DAYS[-1]}T00:00:00", "item_type": "MISSED", "project_id": "DAILY_04", "table_id": 202,
                  "table_name": "RAW_ERP_AR.RECEIPTS", "state": "MISSED", "error_type": "COMMIT",
                  "error_text": "Authorized committer failed", "missed_streak": 1})
    jobruns = []
    for d in DAYS:
        for job, hh, dur in (("DWHM_DAILY_CHECK", "10:00", 300), ("DWHM_DAILY_STATS", "10:30", 1100),
                             ("DWHM_DAILY_PLANS", "18:30", 2300)):
            if d == DAYS[-1] and job == "DWHM_DAILY_PLANS":
                continue
            jobruns.append({"log_id": len(jobruns), "job_name": job, "start_utc": f"{d}T{hh}:00",
                            "start_local": f"{d}T{hh}:00", "status": "SUCCEEDED", "duration_s": dur + random.randint(-60, 60)})
        if dt.date.fromisoformat(d).weekday() == 0:   # Monday
            jobruns.append({"log_id": len(jobruns), "job_name": "DWHM_WEEKLY_AUTOIDX", "start_utc": f"{d}T11:00:00",
                            "start_local": f"{d}T11:00:00", "status": "SUCCEEDED", "duration_s": 600})
    targets = ["base_contract", "base_cases_full_det", "base_amnd", "base_client_det", "base_branch",
               "base_gl_ledgers", "base_receipts", "base_offer"]
    dwh_targets = []
    for d in DAYS:
        for t in targets:
            late = t == "base_cases_full_det" and d == DAYS[-1]
            out = "DID_NOT_RUN" if late else "LOADED"
            dwh_targets.append({"dwh_day": f"{d}T00:00:00", "target": t, "outcome": out,
                                "ok_minutes": None if late else round(random.uniform(1, 25), 1),
                                "merged_rows": random.randint(100, 90000), "first_start_utc": f"{d}T03:00:00",
                                "loaded_at_utc": None if late else f"{d}T0{random.randint(3, 6)}:{random.randint(0, 59):02d}:00",
                                "why": "Pipeline exceeded maximum duration." if late else None})
    now = f"{DAYS[-1]}T09:00:00"
    data = {
        "meta": {"loads_captured_at": now, "dwhm_captured_at": now, "mode": None,
                 "capture_log": {"ok": True, "seconds": 2.1, "at": now}},
        "settings": {"green_pct": 99.5, "red_pct": 97, "part_warn_min": 150, "part_kill_min": 180,
                     "red_last_end": "06:00", "target_last_end": "05:30", "commit_warn": 7, "late_0100": "02:10"},
        "dwh_targets": dwh_targets,
        "nights": nights[::-1], "groups": groups, "parts": [], "items": items, "blocking_now": [],
        "dwh_days": [{"dwh_day": f"{d}T00:00:00", "targets": 600, "loaded": 600 - random.randint(0, 6), "final": "Y",
                      "last_end_utc": f"{d}T06:{random.randint(0, 50):02d}:00", "ok_minutes": 1400} for d in DAYS],
        "dwhm": {"days": [{"d": f"{d}T00:00:00", "crit": 0, "warn": random.randint(0, 4), "gather_failed": 0}
                          for d in DAYS],
                 "codes": [], "pairs": [], "open": [], "slow": [],
                 "stats": [{"d": f"{d}T00:00:00", "code": "GATHERED", "minutes": round(random.uniform(1, 9), 1),
                            "gb": round(random.uniform(5, 140), 1), "p_class": 3} for d in DAYS],
                 "backlog": [{"script_id": 41, "target_table": "BASE_COMMON.BASE_BRANCH", "owner": "BASE_COMMON",
                              "age_days": 12}],
                 "report": [], "jobruns": jobruns, "jobs": [],
                 "snapshot": {"never_analysed": 0, "distinct_tables": 640, "active_indexes": 1900, "unreg_all": 0,
                              "unreg_not_parked": 0}, "unreg": []},
    }
    print(json.dumps(data, indent=1))


if __name__ == "__main__":
    main()
