"""
Runs a lane of 0.3.1 backfill runs one after another (batch_test.py start --postprocess-only), to backfill
missed slices.

  python backfill_queue.py <queue.csv> <lane> [--confirm]

queue.csv: lane,job,missed,ingestion_version,label   (one missed night per row; a table's nights oldest first, one lane)
Per row: start -> watch -> logs; the result is appended to ../output/backfill_<lane>.jsonl. The lane stops at the first
run that does not SUCCEED or whose table result is not SUCCESS, and starts nothing after 17:30 local (the run must
end before the 20:00 DWH freshness gate). Rows already SUCCEEDED in the jsonl are skipped (safe to re-start a lane).
Without --confirm only the plan is printed.
"""
import csv
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
OUTPUT = os.path.join(os.path.dirname(HERE), "output")
LOCAL = timezone(timedelta(hours=1))
LAST_START = (17, 30)


def bt(*args, timeout=3600):
    cmd = [sys.executable, os.path.join(HERE, "batch_test.py"), *args, "--version", "0.3.1"]
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=HERE)
    return p.returncode, p.stdout + p.stderr


def main():
    queue_file, lane = sys.argv[1], sys.argv[2]
    confirm = "--confirm" in sys.argv
    rows = [r for r in csv.DictReader(open(queue_file, encoding="utf-8")) if r["lane"] == lane]
    state_file = os.path.join(OUTPUT, f"backfill_{lane}.jsonl")
    done = set()
    if os.path.exists(state_file):
        for line in open(state_file, encoding="utf-8"):
            rec = json.loads(line)
            if rec.get("state") == "SUCCEEDED" and rec.get("table_status") == "SUCCESS":
                done.add((rec["job"], rec["missed"]))
    for r in rows:
        key = (r["job"], r["missed"])
        if key in done:
            print(f"skip (done) {key}", flush=True)
            continue
        now = datetime.now(LOCAL)
        if (now.hour, now.minute) >= LAST_START:
            print(f"STOP: {now:%H:%M} is past {LAST_START[0]}:{LAST_START[1]:02d}; {key} and later rows not started", flush=True)
            return 2
        args = ["start", "--jobs", r["job"], "--ingestion-version", r["ingestion_version"], "--postprocess-only",
                "--missed", r["missed"], "--label", r["label"], "--allow-busy"]
        if not confirm:
            print("plan:", " ".join(args), flush=True)
            continue
        code, out = bt(*args, "--confirm", timeout=600)
        m = re.search(r"started (ocid1\.dataflowrun\S+)\s+(\S+)", out)
        if code or not m:
            rec = {"job": r["job"], "missed": r["missed"], "state": "NOT_STARTED", "output": out[-2000:]}
            open(state_file, "a", encoding="utf-8").write(json.dumps(rec) + "\n")
            print(f"STOP: start failed for {key}\n{out[-2000:]}", flush=True)
            return 1
        run_id, name = m.group(1), m.group(2)
        print(f"{datetime.now(LOCAL):%H:%M} started {name} for {key}", flush=True)
        _, watched = bt("watch", run_id, timeout=4 * 3600)
        state = watched.strip().splitlines()[-1].split()[1] if watched.strip() else "UNKNOWN"
        _, logs = bt("logs", run_id, timeout=900)
        line = next((l for l in logs.splitlines() if l.strip().startswith(r["job"] + ":")), "")
        # the job name itself may contain ':' (DAILY_00:00_V2), so cut the "<job>:" prefix, never split on ':'
        table_status = line.strip()[len(r["job"]) + 1:].split()[0] if line else "UNKNOWN"
        counts = re.search(r"postprocess (\S+) (\S+)/(\S+) (\S+)s", line)
        rec = {"job": r["job"], "missed": r["missed"], "run": name, "run_id": run_id, "state": state,
               "table_status": table_status, "source": counts.group(2) if counts else None,
               "written": counts.group(3) if counts else None, "seconds": counts.group(4) if counts else None,
               "ended": f"{datetime.now(LOCAL):%Y-%m-%d %H:%M}"}
        open(state_file, "a", encoding="utf-8").write(json.dumps(rec) + "\n")
        print(f"{datetime.now(LOCAL):%H:%M} {name}: {state} / {table_status}  {line.strip()}", flush=True)
        if state != "SUCCEEDED" or table_status != "SUCCESS":
            print(f"STOP: {key} did not succeed", flush=True)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
