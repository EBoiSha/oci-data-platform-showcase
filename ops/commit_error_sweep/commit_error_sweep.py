"""
Daily commit-error sweep (READ-ONLY): PROD audit rows + Object Storage listings -> report, backfill-queue candidates
and DRAFT cleanup files for one go. Nothing here writes to PROD; the drafts need a named go and are run separately.

  python commit_error_sweep.py [--hours 24] [--events-csv <file>] [--out <dir>]

Steps
  1. sweep_events_readonly.sql through the SQLcl CLI: every "Authorized committer" / "Unable to perform rename" audit
     row of the window, with the table's storage, its _DELTA storage, whether the RAW table exists, the group's
     ingestion version. (--events-csv skips the DB call and reads an earlier spool.)
  2. Object Storage ListObjects (GET only) of each table folder and of the _DELTA slice of each failed night.
  3. Per failed night the slice state, and per table folder the objects that matter:
       DROP_RISK  a .parquet deeper than load_dt=<v>/<file>: the nightly drop + re-create over load_dt*.parquet derives
                  a partition value from it -> ORA-14036 -> the RAW table stays dropped
       TEMP       anything under load_dt=<v>/_temporary/ (files or markers): the 0.3.1 preflight refuses the slice
       PARTIAL    part files without _SUCCESS: the RAW table shows part of the night
       EMPTY      only the plain load_dt=<v>/ marker (or nothing): ready for a 0.3.1 backfill if the _DELTA slice has data
       COMPLETE   _SUCCESS + part files (backfilled, or a retry wrote it)
  4. Output under output/<YYYYMMDD_HHMM>/: REPORT.md, sweep.json, events.csv, queue_candidates.csv (backfill_queue.py
     format), listing_<TABLE_ID>_<ldt>.json for every slice that needs a cleanup, and cleanup/ drafts:
       01_quarantine_delete_files_prod.sql  DBMS_CLOUD: per file check size, copy to quarantine/<date>/, check the copy,
                                            delete; DROP_RISK files first, then PARTIAL slices (files only)
       02_delete_markers.py                 Object Storage DeleteObject for the _temporary/ markers DBMS_CLOUD cannot see
                                            (--confirm; re-checks each is still a 0-byte marker)

Times: the audit is local, Object Storage timeCreated is UTC (local = UTC+1, no DST).
"""
import argparse
import csv
import glob
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone

OCI_REST_API_DIR = os.environ.get("OCI_REST_API_DIR", "oci_rest_api")   # OCI REST client and its config file
sys.path.insert(0, OCI_REST_API_DIR)

HERE = os.path.dirname(os.path.abspath(__file__))
LOCAL = timezone(timedelta(hours=1))
BACKFILL_JSONL = os.path.join(os.path.dirname(os.path.dirname(HERE)), "04_BATCH_RUNNER_TEST", "output", "backfill_*.jsonl")
EXPECTED_DB = "EXAMPLEDB_EDPPROD"
CONNECTION = "edpprod_public_low"
NAMESPACE = "examplens"
DBMS_CLOUD_BASE = f"https://{NAMESPACE}.objectstorage.eu-frankfurt-1.oci.customer-oci.com/n/{NAMESPACE}/b"
HOST = re.compile(r"^oci://(?P<bucket>[^@]+)@(?P<ns>[^/]+)$")
# process date in the batch runner's task run id: ..._BATCH_P2OF3_2026_11_11_03_00_13_<epoch ms>_<n>:<TABLE_ID>
TASK_LOAD_DT = re.compile(r"_(\d{4})_(\d\d)_(\d\d)_(\d\d)_(\d\d)_(\d\d)_\d{10,}_")
SLICE_DATA = re.compile(r"^[^/]+=[^/]+/[^/]+\.parquet$")   # what load_dt*.parquet may match without ORA-14036


# ---- classification (pure, unit-tested) -------------------------------------------------------------------------

def load_dt_from_task_run_id(task_run_id):
    m = TASK_LOAD_DT.search(task_run_id or "")
    return "-".join(m.groups()) if m else None


def folder_issues(objects, folder):
    """Objects of a whole table folder (names relative to the bucket) -> drop-risk files and _temporary entries."""
    drop_risk, temp = [], []
    for o in objects:
        rel = o["name"][len(folder):]
        if rel.endswith(".parquet") and not SLICE_DATA.match(rel):
            drop_risk.append(o)
        if "/_temporary" in "/" + rel:
            temp.append(o)
    return drop_risk, temp


def slice_state(objects, slice_prefix):
    """Objects under <folder><partition>=<ldt>/ -> state + the pieces; mirrors batch_runner.slice_problems."""
    data, success, temp, marker, other = [], [], [], [], []
    for o in objects:
        rel = o["name"][len(slice_prefix):]
        if rel == "":
            marker.append(o)                                   # the plain load_dt=<v>/ marker: harmless
        elif rel == "_temporary" or rel.startswith("_temporary/"):
            temp.append(o)
        elif rel == "_SUCCESS":
            success.append(o)
        elif "/" not in rel and not rel.startswith(("_", ".")):
            data.append(o)                                     # a data file the preflight counts
        else:
            other.append(o)
    if data and success:
        state = "COMPLETE"
    elif data:
        state = "PARTIAL"
    elif temp:
        state = "TEMP"
    else:
        state = "EMPTY"
    return {"state": state, "data": data, "success": success, "temp": temp, "marker": marker, "other": other}


def delta_has_data(objects, slice_prefix):
    return any("/" not in o["name"][len(slice_prefix):] and o["name"][len(slice_prefix):]
               and not o["name"][len(slice_prefix):].startswith(("_", ".")) for o in objects)


def slices_written_between(objects, folder, partition, start_utc, end_utc):
    """Fallback when the task run id carries no process date (BACKFILL runs): slices with an object created in the
    run's time window."""
    found = set()
    for o in objects:
        rel = o["name"][len(folder):]
        if not rel.startswith(partition + "=") or not o.get("timeCreated"):
            continue
        created = datetime.fromisoformat(o["timeCreated"].replace("Z", "+00:00"))
        if start_utc - timedelta(minutes=2) <= created <= end_utc + timedelta(minutes=2):
            found.add(rel.split("/", 1)[0].split("=", 1)[1])
    return sorted(found)


def latest_slice_before(objects, folder, partition, start_utc, max_age=timedelta(hours=12)):
    """Pre-batch-runner task run ids (INGESTION_POSTPROCESS__<n>) carry no process date: the night's slice is the
    _DELTA slice written last before the postprocess started (the postprocess reads exactly that slice)."""
    best = None
    for o in objects:
        rel = o["name"][len(folder):]
        if not rel.startswith(partition + "=") or not o.get("timeCreated"):
            continue
        created = datetime.fromisoformat(o["timeCreated"].replace("Z", "+00:00"))
        if start_utc - max_age <= created <= start_utc and (best is None or created > best[0]):
            best = (created, rel.split("/", 1)[0].split("=", 1)[1])
    return best[1] if best else None


def backfill_missed(task_run_id, records):
    """BACKFILL_<label>_<ts>:<TABLE_ID> -> the missed load_dt the backfill driver recorded for that run."""
    run = (task_run_id or "").split(":", 1)[0]
    return next((r["missed"] for r in records if r.get("run") == run), None)


def action_for(state, table_exists, drop_risk_in_folder, delta_ok, is_delta_job=False):
    if is_delta_job:
        return ("CLEANUP TODAY: drop-risk file in the _DELTA folder" if drop_risk_in_folder else
                "no loss (_DELTA step failed, watermark not advanced)")
    if not table_exists:
        return "URGENT: RAW table missing - rebuild (USAGE_STATS pattern) before anything else"
    if drop_risk_in_folder:
        return "CLEANUP TODAY (before the next run): drop-risk file in the folder"
    return {
        "COMPLETE": "none (slice complete)",
        "PARTIAL": "save listing, delete the part files, then backfill the same day",
        "TEMP": "delete the _temporary entries, then backfill",
        "EMPTY": "backfill" if delta_ok else "check: _DELTA slice has no data file (preflight would refuse)",
    }[state]


# ---- I/O ---------------------------------------------------------------------------------------------------------

def read_events(hours, csv_path):
    if csv_path is None:
        csv_path = os.path.join(OUT, "events.csv")
        cmd = ["sql.exe", "-S", "-name", CONNECTION, "@" + os.path.join(HERE, "sweep_events_readonly.sql"),
               str(hours), csv_path]
        p = subprocess.run(cmd, input="exit\n", capture_output=True, text=True, timeout=600, cwd=HERE)
        if not os.path.exists(csv_path):
            sys.exit(f"SQLcl wrote no spool ({p.returncode}): {p.stdout[-1500:]} {p.stderr[-1500:]}")
    with open(csv_path, encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if r.get("DB_NAME")]
    bad = {r["DB_NAME"] for r in rows} - {EXPECTED_DB}
    if bad:
        sys.exit(f"wrong database in the spool: {bad}")
    return rows


def bucket_of(host):
    m = HOST.match(host or "")
    if not m or m["ns"] != NAMESPACE:
        raise ValueError(f"unexpected HOST {host!r}")
    return m["bucket"]


def to_utc(local_iso):
    return datetime.fromisoformat(local_iso).replace(tzinfo=LOCAL).astimezone(timezone.utc)


def label_for(table_name, ldt, used):
    base = re.sub(r"[^A-Z]", "", table_name.upper())[:6] + ldt[5:7] + ldt[8:10]
    label, n = base, 2
    while label in used:
        label, n = f"{base}{n}", n + 1
    used.add(label)
    return label


def main():
    global OUT
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=24)
    ap.add_argument("--events-csv")
    ap.add_argument("--out")
    args = ap.parse_args()
    now = datetime.now(LOCAL)
    OUT = args.out or os.path.join(HERE, "output", f"{now:%Y%m%d_%H%M}")
    os.makedirs(OUT, exist_ok=True)
    for stale in glob.glob(os.path.join(OUT, "listing_*.json")) + glob.glob(os.path.join(OUT, "cleanup", "*")):
        os.remove(stale)                                       # a re-run into the same folder starts clean

    from oci_rest_client import OCIConfig
    from object_storage_client import ObjectStorageClient
    store = ObjectStorageClient(OCIConfig.from_file(os.path.join(OCI_REST_API_DIR, "config")))

    events = read_events(args.hours, args.events_csv)
    backfills = []
    for path in glob.glob(BACKFILL_JSONL):
        with open(path, encoding="utf-8") as f:
            backfills += [json.loads(line) for line in f if line.strip()]
    folders, results, files_to_remove, markers_to_remove = {}, [], [], []
    delta_folders, seen_slices = {}, set()
    for ev in events:
        bucket, folder = bucket_of(ev["HOST"]), ev["LOCATION"].lstrip("/")
        is_delta_job = ev["TABLE_NAME"].endswith("_DELTA")
        if (bucket, folder) not in folders:
            objs = store.list_objects(NAMESPACE, bucket, prefix=folder)
            folders[(bucket, folder)] = {"objects": objs, "issues": folder_issues(objs, folder), "tables": set(),
                                         "delta_job": is_delta_job}
        fol = folders[(bucket, folder)]
        fol["tables"].add(ev["TABLE_ID"])
        objs, (drop_risk, temp_all) = fol["objects"], fol["issues"]
        ldt = load_dt_from_task_run_id(ev["TASK_RUN_ID"]) or backfill_missed(ev["TASK_RUN_ID"], backfills)
        if not ldt and is_delta_job:
            ldt = latest_slice_before(objs, folder, ev["PARTITION_NAME"], to_utc(ev["END_LOCAL"] or ev["START_LOCAL"]))
        if not ldt and ev.get("DELTA_LOCATION"):
            dkey = (bucket_of(ev["DELTA_HOST"]), ev["DELTA_LOCATION"].lstrip("/"))
            if dkey not in delta_folders:
                delta_folders[dkey] = store.list_objects(NAMESPACE, dkey[0], prefix=dkey[1])
            ldt = latest_slice_before(delta_folders[dkey], dkey[1], ev["DELTA_PARTITION"], to_utc(ev["START_LOCAL"]))
        load_dts = [ldt] if ldt else slices_written_between(objs, folder, ev["PARTITION_NAME"], to_utc(ev["START_LOCAL"]),
                                                        to_utc(ev["END_LOCAL"] or ev["START_LOCAL"]))
        if not load_dts:
            results.append({**_ev(ev), "ldt": None, "state": "UNKNOWN",
                            "action": "check by hand: no process date in the task run id and no object written"})
            continue
        for ldt in load_dts:
            if (ev["TABLE_ID"], ldt) in seen_slices:
                continue
            seen_slices.add((ev["TABLE_ID"], ldt))
            prefix = f"{folder}{ev['PARTITION_NAME']}={ldt}/"
            st = slice_state([o for o in objs if o["name"].startswith(prefix)], prefix)
            delta_ok = None
            if ev.get("DELTA_LOCATION"):
                dprefix = f"{ev['DELTA_LOCATION'].lstrip('/')}{ev['DELTA_PARTITION']}={ldt}/"
                delta_ok = delta_has_data(store.list_objects(NAMESPACE, bucket_of(ev["DELTA_HOST"]), prefix=dprefix),
                                          dprefix)
            table_exists = ev["TABLE_EXISTS"] == "1"
            res = {**_ev(ev), "ldt": ldt, "state": st["state"],
                   "data_files": len(st["data"]), "success": bool(st["success"]), "temp_entries": len(st["temp"]),
                   "other_entries": [o["name"][len(prefix):] for o in st["other"]],
                   "delta_has_data": delta_ok, "table_exists": table_exists,
                   "drop_risk_in_folder": len(drop_risk), "temp_in_folder": len(temp_all),
                   "is_delta_job": is_delta_job,
                   "action": action_for(st["state"], table_exists, bool(drop_risk), delta_ok, is_delta_job)}
            results.append(res)
            if st["state"] in ("PARTIAL", "TEMP"):
                with open(os.path.join(OUT, f"listing_{ev['TABLE_ID']}_{ldt}.json"), "w", encoding="utf-8") as f:
                    json.dump([o for o in objs if o["name"].startswith(prefix)], f, indent=1)
            if st["state"] == "PARTIAL" and not is_delta_job:
                files_to_remove += [(bucket, o, "PARTIAL", ev["TABLE_ID"]) for o in st["data"]]
    # folder-wide: drop-risk files and _temporary entries of any slice of the swept tables
    for (bucket, folder), fol in folders.items():
        drop_risk, temp_all = fol["issues"]
        tid = ",".join(sorted(fol["tables"]))
        drop_names = {o["name"] for o in drop_risk}
        files_to_remove = [(bucket, o, "DROP_RISK", tid) for o in drop_risk] + files_to_remove
        for o in temp_all:
            if o["name"] in drop_names or fol["delta_job"]:   # _DELTA leftovers: harmless unless drop-risk
                continue
            if o["name"].endswith("/") and o.get("size", 0) == 0:
                markers_to_remove.append((bucket, o, tid))
            else:
                files_to_remove.append((bucket, o, "TEMP_FILE", tid))

    write_outputs(now, args.hours, events, results, folders, files_to_remove, markers_to_remove)


def _ev(ev):
    return {"table_id": ev["TABLE_ID"], "job": ev["JOB"], "project": ev["PROJECT_ID"], "schema": ev["SCHEMA_NAME"],
            "table": ev["TABLE_NAME"], "start_local": ev["START_LOCAL"], "signature": ev["SIGNATURE"],
            "task_run_id": ev["TASK_RUN_ID"], "run_mode": ev["RUN_MODE"], "ingestion_version": ev["INGESTION_VERSION"],
            "later_success_local": ev["LATER_SUCCESS_LOCAL"], "table_created_utc": ev["TABLE_CREATED_UTC"]}


# ---- outputs -----------------------------------------------------------------------------------------------------

def write_outputs(now, hours, events, results, folders, files_to_remove, markers_to_remove):
    with open(os.path.join(OUT, "sweep.json"), "w", encoding="utf-8") as f:
        json.dump({"run_local": f"{now:%Y-%m-%d %H:%M}", "hours": hours, "results": results,
                   "files_to_remove": [{"bucket": b, "name": o["name"], "size": o.get("size"), "kind": k, "table_ids": t}
                                       for b, o, k, t in files_to_remove],
                   "markers_to_remove": [{"bucket": b, "name": o["name"], "table_ids": t}
                                         for b, o, t in markers_to_remove]}, f, indent=1, default=str)

    # backfill candidates: EMPTY slices with a _DELTA slice, plus PARTIAL / TEMP ones (after their cleanup)
    used, by_table = set(), defaultdict(list)
    for r in results:
        if r["state"] in ("EMPTY", "PARTIAL", "TEMP") and r["table_exists"] and r.get("delta_has_data"):
            by_table[r["job"]].append(r)
    with open(os.path.join(OUT, "queue_candidates.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["lane", "job", "missed", "ingestion_version", "label", "slice_state"])
        for i, (job, rows) in enumerate(sorted(by_table.items())):
            for r in sorted(rows, key=lambda r: r["ldt"]):            # a table's nights oldest first, one lane
                w.writerow([chr(ord("A") + i % 26), job, r["ldt"], r["ingestion_version"] or "?",
                            label_for(r["table"], r["ldt"], used), r["state"]])

    lines = [f"# Commit-error sweep {now:%Y-%m-%d %H:%M} local (last {hours} h, read-only)", "",
             f"{len(events)} audit row(s) with a commit-error signature; {len(folders)} table folder(s) listed.", ""]
    urgent = [r for r in results if r.get("action", "").startswith(("URGENT", "CLEANUP TODAY"))]
    lines += ["## Needs action before the next night", ""]
    lines += ([f"- **{r['table_id']} {r['job']}** {r.get('ldt')}: {r['action']}" for r in urgent] or ["- nothing"])
    lines += ["", "## Failed nights", "",
              "| TABLE_ID | Job | Failed (local) | Sig | load_dt | Slice | Files | _SUCCESS | _temporary | _DELTA data | Table | Action |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in results:
        lines.append(f"| {r['table_id']} | {r['job']} | {r['start_local'][5:16].replace('T', ' ')} | "
                     f"{'AUTH' if r['signature'] == 'AUTHORIZED_COMMITTER' else r['signature']} | {r.get('ldt')} | "
                     f"{r['state']} | {r.get('data_files', '')} | {'y' if r.get('success') else '-'} | "
                     f"{r.get('temp_entries', '')} | {_yn(r.get('delta_has_data'))} | {_yn(r.get('table_exists'))} | "
                     f"{r['action']} |")
    lines += ["", "## Folder-wide objects to remove (all slices of the swept tables)", ""]
    if not files_to_remove and not markers_to_remove:
        lines.append("- none")
    for b, o, k, t in files_to_remove:
        if k != "PARTIAL":
            lines.append(f"- {k} ({t}) `{o['name']}` {o.get('size')} B, created {o.get('timeCreated')}")
    partial = defaultdict(int)
    for b, o, k, t in files_to_remove:
        if k == "PARTIAL":
            partial[(t, o["name"].rsplit("/", 1)[0])] += 1
    for (t, p), n in partial.items():
        lines.append(f"- PARTIAL ({t}) `{p}/`: {n} part files (listing saved)")
    for b, o, t in markers_to_remove:
        lines.append(f"- MARKER ({t}) `{o['name']}` (0 B; DBMS_CLOUD cannot see it)")
    lines += ["", "## Files", "", "- `queue_candidates.csv`: 0.3.1 backfill candidates (recount before a go; re-check "
              "versions in EDP_BATCH_GROUP_CFG)",
              "- `cleanup/`: DRAFTS, each needs a named go" if (files_to_remove or markers_to_remove) else
              "- no cleanup drafts (nothing to remove)"]
    with open(os.path.join(OUT, "REPORT.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    if files_to_remove or markers_to_remove:
        os.makedirs(os.path.join(OUT, "cleanup"), exist_ok=True)
    if files_to_remove:
        write_cleanup_sql(now, files_to_remove)
    if markers_to_remove:
        write_marker_script(now, markers_to_remove)
    print("\n".join(lines))
    print(f"\n-> {OUT}")


def _yn(v):
    return "?" if v is None else ("y" if v else "**NO**")


def write_cleanup_sql(now, files):
    day = f"{now:%Y%m%d}"
    entries = "\n".join(f"  add('{b}', '{o['name']}', {int(o.get('size') or 0)}, '{k}');" for b, o, k, _ in files)
    folders = sorted({(b, o["name"].split("load_dt=")[0]) for b, o, _, _ in files})
    checks = "\n".join(
        f"SELECT '{b}/{p}' folder, COUNT(*) stray FROM DBMS_CLOUD.LIST_OBJECTS('OCI$RESOURCE_PRINCIPAL', '{DBMS_CLOUD_BASE}/{b}/o/{p}')\n"
        f"WHERE object_name NOT LIKE 'load_dt=____-__-__-__-__-__/part-%.parquet' AND object_name NOT LIKE 'load_dt=____-__-__-__-__-__/_SUCCESS';"
        for b, p in folders)
    sql = f"""-- =====================================================================
-- DATA LAKE | RAW CLEANUP | commit-error leftovers (PROD) - DRAFT from commit_error_sweep.py {now:%Y-%m-%d %H:%M} local
-- ---------------------------------------------------------------------
--   ENVIRONMENT : PROD (EXAMPLEDB_EDPPROD), run as ADMIN. NEEDS A NAMED GO.
--   What        : {len(files)} object(s): {sum(1 for f in files if f[2] == 'DROP_RISK')} DROP_RISK (ORA-14036 at the next run),
--                 {sum(1 for f in files if f[2] == 'TEMP_FILE')} other _temporary file(s), {sum(1 for f in files if f[2] == 'PARTIAL')} part file(s) of PARTIAL slices.
--   Per object  : check it still exists with the listed size, copy to quarantine/{day}/<same name>, check the copy's
--                 size, delete the original. Any mismatch raises and stops the block (nothing after it runs).
--   PARTIAL     : deleting the part files removes that night's partial rows from RAW until the 0.3.1 backfill of
--                 the slice runs, so run the backfill the same day. Listings: ../listing_<TABLE_ID>_<ldt>.json
--   Rollback    : copy the quarantined objects back to their original names.
-- =====================================================================
SET DEFINE OFF
SET SERVEROUTPUT ON SIZE UNLIMITED

SELECT SYS_CONTEXT('USERENV','DB_NAME') AS db FROM dual;   -- expect EXAMPLEDB_EDPPROD

PROMPT == before: stray objects per folder (DBMS_CLOUD hides the 0-byte markers) ==
{checks}

DECLARE
  TYPE t_obj IS RECORD (bucket VARCHAR2(64), name VARCHAR2(1000), bytes NUMBER, kind VARCHAR2(16));
  TYPE t_list IS TABLE OF t_obj;
  l    t_list := t_list();
  base CONSTANT VARCHAR2(200) := '{DBMS_CLOUD_BASE}';
  PROCEDURE add(b VARCHAR2, n VARCHAR2, s NUMBER, k VARCHAR2) IS
  BEGIN l.EXTEND; l(l.COUNT).bucket := b; l(l.COUNT).name := n; l(l.COUNT).bytes := s; l(l.COUNT).kind := k; END;
  FUNCTION size_of(uri VARCHAR2) RETURN NUMBER IS
  BEGIN
    RETURN JSON_VALUE(DBMS_CLOUD.GET_METADATA('OCI$RESOURCE_PRINCIPAL', uri), '$."Content-Length"' RETURNING NUMBER);
  END;
BEGIN
{entries}
  FOR i IN 1 .. l.COUNT LOOP
    DECLARE
      src VARCHAR2(1200) := base || '/' || l(i).bucket || '/o/' || l(i).name;
      dst VARCHAR2(1200) := base || '/' || l(i).bucket || '/o/quarantine/{day}/' || l(i).name;
    BEGIN
      IF size_of(src) <> l(i).bytes THEN
        RAISE_APPLICATION_ERROR(-20001, 'size changed, stop: ' || l(i).name);
      END IF;
      DBMS_CLOUD.COPY_OBJECT(source_credential_name => 'OCI$RESOURCE_PRINCIPAL', source_object_uri => src,
                             target_object_uri => dst, target_credential_name => 'OCI$RESOURCE_PRINCIPAL');
      IF size_of(dst) <> l(i).bytes THEN
        RAISE_APPLICATION_ERROR(-20002, 'quarantine copy size mismatch, stop: ' || l(i).name);
      END IF;
      DBMS_CLOUD.DELETE_OBJECT(credential_name => 'OCI$RESOURCE_PRINCIPAL', object_uri => src);
      DBMS_OUTPUT.PUT_LINE(l(i).kind || ' quarantined + deleted: ' || l(i).name || ' (' || l(i).bytes || ' B)');
    END;
  END LOOP;
END;
/

PROMPT == after: expect stray 0 per folder ==
{checks}
"""
    with open(os.path.join(OUT, "cleanup", "01_quarantine_delete_files_prod.sql"), "w", encoding="utf-8") as f:
        f.write(sql)
    # read-only twin: same list and declarations, size checks only (proves the block compiles, the files still match)
    body = sql[sql.index("DECLARE"):sql.index("PROMPT == after")]
    loop = body[body.index("      IF size_of(src)"):body.index("    END;\n  END LOOP;")]
    check = ("      IF size_of(src) <> l(i).bytes THEN\n"
             "        DBMS_OUTPUT.PUT_LINE('MISMATCH ' || l(i).name);\n"
             "      ELSE\n        n_ok := n_ok + 1;\n      END IF;\n")
    body = body.replace(loop, check).replace("  l    t_list := t_list();", "  l    t_list := t_list();\n  n_ok NUMBER := 0;")
    body = body.replace("  END LOOP;\nEND;", "  END LOOP;\n  DBMS_OUTPUT.PUT_LINE(n_ok || ' of ' || l.COUNT || "
                                              "' objects present with the listed size');\nEND;")
    with open(os.path.join(OUT, "cleanup", "00_precheck_readonly.sql"), "w", encoding="utf-8") as f:
        f.write("-- READ-ONLY twin of 01_quarantine_delete_files_prod.sql: size check of every listed object, "
                "no copy, no delete.\nSET DEFINE OFF\nSET SERVEROUTPUT ON SIZE UNLIMITED\n"
                "SELECT SYS_CONTEXT('USERENV','DB_NAME') AS db FROM dual;   -- expect EXAMPLEDB_EDPPROD\n" + body)


def write_marker_script(now, markers):
    names = "\n".join(f'    ("{b}", "{o["name"]}"),' for b, o, _ in markers)
    script = f'''"""
DRAFT from commit_error_sweep.py {now:%Y-%m-%d %H:%M} local. NEEDS A NAMED GO. PROD Object Storage DeleteObject of
{len(markers)} 0-byte _temporary/ marker(s) that DBMS_CLOUD cannot see; they make the 0.3.1 preflight refuse the slice.
Each is re-checked first (still listed, still 0 bytes, name ends in "/"); anything else stops the script.

  python 02_delete_markers.py            prints the plan
  python 02_delete_markers.py --confirm  deletes
"""
import os
import sys
sys.path.insert(0, os.environ["OCI_REST_API_DIR"])
from oci_rest_client import OCIConfig
from object_storage_client import ObjectStorageClient

NAMESPACE = "{NAMESPACE}"
MARKERS = [
{names}
]

store = ObjectStorageClient(OCIConfig.from_file(os.path.join(os.environ["OCI_REST_API_DIR"], "config")))
for bucket, name in MARKERS:
    found = [o for o in store.list_objects(NAMESPACE, bucket, prefix=name) if o["name"] == name]
    if not name.endswith("/") or len(found) != 1 or (found[0].get("size") or 0) != 0:
        sys.exit(f"STOP: {{name}} is not a single 0-byte marker any more: {{found}}")
    if "--confirm" not in sys.argv:
        print("plan: delete", bucket, name)
        continue
    store.delete_object(NAMESPACE, bucket, name)
    left = [o for o in store.list_objects(NAMESPACE, bucket, prefix=name) if o["name"] == name]
    print("deleted" if not left else "STILL THERE", bucket, name)
'''
    with open(os.path.join(OUT, "cleanup", "02_delete_markers.py"), "w", encoding="utf-8") as f:
        f.write(script)


if __name__ == "__main__":
    main()
