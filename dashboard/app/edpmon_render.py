"""edpmon-render: builds the EDP status page (one self-contained HTML file: CSS, JS, SVG and data inline; nothing
loaded from outside) from the dashboard store.

  edpmon-render --db --out /usr/share/nginx/edp-status/index.html   # on the VM (systemd timer), as EDPMON_RO
  edpmon-render --from-json data.json --out index.html              # design loop on a laptop, no database
  edpmon-render --db --write-json data.json --out index.html        # also keep what was read (debugging)

All times on the page are local. Ingestion audit times are local already; DWHM log times are UTC (+1 h here).
"""
import argparse
import datetime as dt
import json
import os
import re
import statistics
import urllib.parse
from collections import Counter, defaultdict

from jinja2 import Environment, FileSystemLoader, select_autoescape
from markupsafe import Markup

HERE = os.path.dirname(os.path.abspath(__file__))
LOCAL_OFFSET = dt.timedelta(hours=1)
COL = {"GREEN": "#16a34a", "AMBER": "#d97706", "RED": "#dc2626", "GREY": "#94a3b8"}
LABEL = {"GREEN": "On track", "AMBER": "Watch", "RED": "Action", "GREY": "No data"}
ERR = {"LOGIN": "password / login", "COMMIT": "commit (Authorized committer)", "SOURCE_STANDBY": "source on standby",
       "TIME_LIMIT": "time limit / run killed", "CONNECTION": "connection", "CONFIG": "configuration",
       "OTHER": "other error", None: "not started"}
STATE = {"NOT_STARTED": "not started", "RUNNING": "still running", "MISSED": "failed"}
JOBS = [  # job, label, UTC time, rule
    ("DWHM_DAILY_CHECK", "Daily check", "10:00", "daily"), ("DWHM_DAILY_STATS", "Statistics", "10:30", "daily"),
    ("DWHM_DAILY_PLANS", "Plan check", "18:30", "daily"), ("DWHM_WEEKLY_AUTOIDX", "Weekly report", "11:00", "mon"),
    ("DWHM_MONTHLY_SIZE", "Monthly report", "11:00", "sat1")]
MASK = [(re.compile(r"(?i)(password|pwd|secret)(\s*[=:]\s*)\S+"), r"\1\2***"),
        (re.compile(r"//[^/:@\s]+:[^@\s]+@"), "//***:***@")]


# ---- small helpers ---------------------------------------------------------------------------------------------------
def ts(s):
    return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S") if s else None


def day(s):
    return dt.date.fromisoformat(s[:10]) if s else None


def dlabel(d):
    return f"{d:%a} {d.day} {d:%b}"


def hm(s, shift=None):
    t = ts(s) if isinstance(s, str) else s
    if not t:
        return "–"
    return (t + shift if shift else t).strftime("%H:%M")


def mask(t, n=300):
    t = t or ""
    for rx, rep in MASK:
        t = rx.sub(rep, t)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:n] + ("…" if len(t) > n else "")


def num(v, d=0):
    if v is None:
        return "–"
    return f"{v:,.{d}f}"


# ---- charts (inline SVG, one series each, native hover via <title>) -------------------------------------------------
def svg_line(points, lo, hi, w=520, h=150, bands=None, fmt=lambda v: f"{v:g}", ticks=(), status=None, label=""):
    """points: [(x label, value or None, tooltip)]; bands: [(from, to, fill)]."""
    x0, y0, x1, y1 = 34, 8, w - 8, h - 20
    n = max(len(points) - 1, 1)

    def X(i):
        return x0 + (x1 - x0) * i / n

    def Y(v):
        v = min(max(v, lo), hi)
        return y1 - (y1 - y0) * (v - lo) / (hi - lo)

    o = [f"<svg viewBox='0 0 {w} {h}' class='chart' role='img' aria-label='{label}'>"]
    for a, b, fill in bands or []:
        o.append(f"<rect x='{x0}' y='{Y(b):.1f}' width='{x1 - x0}' height='{Y(a) - Y(b):.1f}' fill='{fill}'/>")
    for t in ticks:
        o.append(f"<line x1='{x0}' x2='{x1}' y1='{Y(t):.1f}' y2='{Y(t):.1f}' class='grid'/>"
                 f"<text x='{x0 - 4}' y='{Y(t) + 3:.1f}' class='ax' text-anchor='end'>{fmt(t)}</text>")
    path, seg = [], []
    for i, (_, v, _) in enumerate(points):
        if v is None:
            if seg:
                path.append(seg)
            seg = []
        else:
            seg.append(f"{X(i):.1f},{Y(v):.1f}")
    if seg:
        path.append(seg)
    for s in path:
        o.append(f"<polyline points='{' '.join(s)}' fill='none' stroke='#1f2937' stroke-width='2' "
                 f"stroke-linejoin='round'/>")
    step = max(1, len(points) // 10)
    for i, (xl, v, tip) in enumerate(points):
        if i % step == 0 or i == len(points) - 1:
            o.append(f"<text x='{X(i):.1f}' y='{h - 5}' class='ax' text-anchor='middle'>{xl}</text>")
        if v is None:
            continue
        c = COL[status(v)] if status else "#1f2937"
        o.append(f"<g class='pt'><circle cx='{X(i):.1f}' cy='{Y(v):.1f}' r='4' fill='{c}' stroke='#fff' "
                 f"stroke-width='2'/><circle cx='{X(i):.1f}' cy='{Y(v):.1f}' r='10' fill='transparent'>"
                 f"<title>{tip}</title></circle></g>")
    o.append("</svg>")
    return Markup("".join(o))


def svg_bars(points, w=520, h=150, color="#2563eb", label="", ref=None):
    """points: [(x label, value, tooltip, highlight colour or None)]."""
    x0, y0, x1, y1 = 8, 14, w - 8, h - 20
    mx = max([p[1] or 0 for p in points] + [ref or 0, 1])
    slot = (x1 - x0) / max(len(points), 1)
    bw = max(min(slot - 4, 26), 3)
    o = [f"<svg viewBox='0 0 {w} {h}' class='chart' role='img' aria-label='{label}'>",
         f"<line x1='{x0}' x2='{x1}' y1='{y1}' y2='{y1}' class='base'/>"]
    if ref:
        yr = y1 - (y1 - y0) * ref / mx
        o.append(f"<line x1='{x0}' x2='{x1}' y1='{yr:.1f}' y2='{yr:.1f}' class='ref'/>")
    step = max(1, len(points) // 10)
    for i, (xl, v, tip, hi) in enumerate(points):
        x = x0 + slot * i + (slot - bw) / 2
        bh = (y1 - y0) * (v or 0) / mx
        r = min(4, bw / 2, bh)
        o.append(f"<g class='bar'><path d='M{x:.1f},{y1} v{-(bh - r):.1f} q0,{-r:.1f} {r:.1f},{-r:.1f} "
                 f"h{bw - 2 * r:.1f} q{r:.1f},0 {r:.1f},{r:.1f} v{bh - r:.1f} z' fill='{hi or color}'/>"
                 f"<rect x='{x0 + slot * i:.1f}' y='{y0}' width='{slot:.1f}' height='{y1 - y0}' fill='transparent'>"
                 f"<title>{tip}</title></rect></g>")
        if i % step == 0 or i == len(points) - 1:
            o.append(f"<text x='{x + bw / 2:.1f}' y='{h - 5}' class='ax' text-anchor='middle'>{xl}</text>")
    o.append("</svg>")
    return Markup("".join(o))


# ---- loads -----------------------------------------------------------------------------------------------------------
def loads_view(data, now_local):
    S = data["settings"]
    nights = sorted(data["nights"], key=lambda r: r["night"], reverse=True)
    by = lambda rows, k: _group(rows, k)
    groups, parts, items = by(data["groups"], "night"), by(data["parts"], "night"), by(data["items"], "night")
    dwh = {r["dwh_day"][:10]: r for r in data["dwh_days"]}
    out = []
    for n in nights[:7]:
        key = n["night"][:10]
        it = items.get(key, [])
        missed = [i for i in it if i["item_type"] == "MISSED"]
        streak = max([i.get("missed_streak") or 0 for i in missed] + [0])
        rep = [i for i in missed if (i.get("missed_streak") or 0) >= 2]
        rep_new = [i for i in rep if i.get("missed_streak") == 2]
        long_parts = sorted([p for p in parts.get(key, []) if (p.get("minutes") or 0) > S["part_warn_min"]],
                            key=lambda p: -p["minutes"])
        gs = sorted(groups.get(key, []), key=lambda g: (g.get("block_hhmi") or "99", g["project_id"]))
        for g in gs:
            g["window"] = f"{hm(g.get('first_start'))}–{hm(g.get('last_end'))}"
            g["issue"] = bool(g.get("missed") or g.get("auto_reloaded") or g.get("rerun") or g.get("blocking")
                              or (g.get("max_part_min") or 0) > S["part_warn_min"]
                              or (g.get("expected") and not g.get("effective")))
        end_0100 = hm(n.get("end_0100"))
        flags = [
            ("01:00 groups ended", end_0100, f"limit {S['late_0100']}",
             "AMBER" if end_0100 != "–" and end_0100 > S["late_0100"] else "GREEN"),
            ("commit errors", n.get("commit_errors", 0), f"limit {S['commit_warn']}; reloaded {n.get('auto_reloaded', 0)}",
             "AMBER" if (n.get("commit_errors") or 0) > S["commit_warn"] else "GREEN"),
            ("tables missed 2+ nights running", len(rep),
             (f"{len(rep_new)} newly repeated; " if rep_new else "") +
             (f"known: {', '.join(str(i['table_id']) for i in rep if i not in rep_new)} ({streak}+ nights)"
              if len(rep) > len(rep_new) else ""),
             "AMBER" if rep_new else "GREY" if rep else "GREEN"),
            ("longest batch part", f"{n.get('max_part_min') or 0} min", f"limit {S['part_warn_min']} / kill {S['part_kill_min']}",
             "AMBER" if (n.get("max_part_min") or 0) > S["part_warn_min"] else "GREEN"),
            ("blocking RUNNING rows", n.get("blocking", 0), "older than 3 h", "AMBER" if n.get("blocking") else "GREEN"),
        ]
        d = dwh.get(key)
        out.append({
            **n, "key": key, "label": dlabel(day(key)), "groups": gs, "long_parts": long_parts, "flags": flags,
            "missed_items": sorted(missed, key=lambda i: (-(i.get("missed_streak") or 0), i["project_id"])),
            "missed_summary": _missed_summary(missed),
            "reloaded": [i for i in it if i["item_type"] == "RELOADED"],
            "rerun": [i for i in it if i["item_type"] == "RERUN"],
            "uncounted": [i for i in it if i["item_type"] in ("NO_AUDIT", "NOT_ONBOARDED")],
            "dwh": d, "dwh_last": hm(d.get("last_end_utc"), LOCAL_OFFSET) if d else "–", "note": (n.get("status_reason") or "").split("; ")[0] or _night_note(n),
        })
    trend = sorted(nights[:30], key=lambda r: r["night"])

    def eff_status(v):
        return "GREEN" if v >= S["green_pct"] else "AMBER" if v >= S["red_pct"] else "RED"

    def mins(s):
        t = ts(s)
        return t.hour * 60 + t.minute if t else None

    lab = lambda r: str(day(r["night"]).day)
    charts = {
        "eff": svg_line([(lab(r), r.get("effective_pct"), f"{dlabel(day(r['night']))}: {r.get('effective_pct')} % "
                          f"({r.get('effective')} of {r.get('expected')}) · {LABEL[r['status']]}") for r in trend],
                        lo=95, hi=100, ticks=(95, 97, 99.5, 100), status=eff_status, label="Effective load rate per night",
                        bands=[(99.5, 100, "#EAFBF4"), (97, 99.5, "#fef6e7"), (95, 97, "#FDECEE")]),
        "commit": svg_bars([(lab(r), r.get("commit_errors") or 0,
                             f"{dlabel(day(r['night']))}: {r.get('commit_errors') or 0} commit errors, "
                             f"{r.get('auto_reloaded') or 0} auto-reloaded", None) for r in trend],
                           ref=S["commit_warn"], label="Commit errors per night"),
        "last": svg_line([(lab(r), mins(r.get("last_load_end")), f"{dlabel(day(r['night']))}: last load "
                           f"{r.get('last_load_hhmi')}") for r in trend], lo=240, hi=420, ticks=(240, 300, 330, 360, 420),
                         fmt=lambda v: f"{int(v) // 60:02d}:{int(v) % 60:02d}", label="Last load end per night",
                         status=lambda v: "GREEN" if v <= 330 else "AMBER" if v <= 360 else "RED",
                         bands=[(240, 330, "#EAFBF4"), (330, 360, "#fef6e7"), (360, 420, "#FDECEE")]),
        "e0100": svg_line([(lab(r), mins(r.get("end_0100")), f"{dlabel(day(r['night']))}: 01:00 groups ended "
                            f"{hm(r.get('end_0100'))}") for r in trend], lo=90, hi=180, ticks=(90, 120, 130, 180),
                          fmt=lambda v: f"{int(v) // 60:02d}:{int(v) % 60:02d}", label="01:00 groups end per night",
                          status=lambda v: "GREEN" if v <= 130 else "AMBER", bands=[(90, 130, "#EAFBF4"), (130, 180, "#fef6e7")]),
    }
    return {"nights": out, "charts": charts, "trend_n": len(trend)}


def _missed_summary(missed):
    """Missed tables per group and reason, largest first: the readable view of a bad night."""
    c = Counter((i["project_id"], ERR.get(i["error_type"], i["error_type"].lower()) if i.get("error_type")
                 else STATE.get(i["state"], i["state"].lower())) for i in missed)
    return [{"project_id": g, "why": w, "n": n} for (g, w), n in sorted(c.items(), key=lambda kv: (-kv[1], kv[0]))]


def _night_note(n):
    bits = []
    if n.get("auto_reloaded"):
        bits.append(f"{n['auto_reloaded']} commit error{'s' if n['auto_reloaded'] > 1 else ''}, reloaded")
    if n.get("missed"):
        bits.append(f"{n['missed']} missed")
    return ", ".join(bits)


def _group(rows, k):
    g = defaultdict(list)
    for r in rows:
        g[(r.get(k) or "")[:10]].append(r)
    return g


# ---- DWHM ------------------------------------------------------------------------------------------------------------
def dwhm_view(data, now_utc):
    D = data["dwhm"]
    days = {r["d"][:10]: r for r in D["days"]}
    runs = sorted(D["jobruns"], key=lambda r: r["start_utc"])
    first_hist = day(runs[0]["start_utc"]) if runs else None
    for r in runs:
        prev = [p["duration_s"] for p in runs if p["job_name"] == r["job_name"] and p["start_utc"] < r["start_utc"]][-7:]
        r["median_s"] = statistics.median(prev) if len(prev) >= 3 else None
        # slow = over max(2 x median, median + 10 min) of the job's last 7 runs (the NIGHT_SLOW rule shape)
        r["slow"] = bool(r["median_s"] and r["duration_s"] > max(2 * r["median_s"], r["median_s"] + 600))
    run_by_day = defaultdict(dict)
    for r in runs:
        run_by_day[r["start_utc"][:10]][r["job_name"]] = r
    pairs = D["pairs"]
    first_seen = {}
    for p in sorted(pairs, key=lambda p: p["d"]):
        first_seen.setdefault((p["code"], p.get("script_id"), p.get("object_name")), p["d"][:10])
    stats_by_day = _group(D["stats"], "d")
    today = now_utc.date()

    def expected(d):
        out = []
        for job, lbl, at, rule in JOBS:
            if rule == "mon" and d.weekday() != 0 or rule == "sat1" and not (d.weekday() == 5 and d.day <= 7):
                continue
            due = dt.datetime.combine(d, dt.time.fromisoformat(at)) + dt.timedelta(minutes=30)
            if due <= now_utc:
                out.append(job)
        return out

    tiles = []
    for i in range(7):
        d = today - dt.timedelta(days=i)
        k = d.isoformat()
        row, ran = days.get(k, {}), run_by_day.get(k, {})
        exp = expected(d)
        known_hist = first_hist is not None and d >= first_hist
        missing = [j for j in exp if j not in ran] if known_hist else []
        failed = [j for j, r in ran.items() if r["status"] != "SUCCEEDED"]
        slow = [j for j, r in ran.items() if r["slow"]]
        new = [p for p in pairs if p["d"][:10] == k and p.get("is_known") == "N"
               and p["check_name"] in ("INDEX", "TABLE", "PLAN", "REGISTER")      # NIGHT_SLOW: Loads section
               and first_seen[(p["code"], p.get("script_id"), p.get("object_name"))] == k]
        crit, gf = row.get("crit", 0), row.get("gather_failed", 0)
        if crit or failed or missing:
            st = "RED"
        elif slow or gf or new:
            st = "AMBER"
        elif not row and not ran:
            st = "GREY"
        else:
            st = "GREEN"
        notes = ([f"CRIT {crit}"] if crit else []) + [f"{_job_label(j)} missing" for j in missing] + \
                [f"{_job_label(j)} failed" for j in failed] + \
                [f"{_job_label(j)} {round(ran[j]['duration_s'] / 60)} min (slow)" for j in slow] + \
                ([f"{len(new)} new plan / index finding{'s' if len(new) > 1 else ''}"] if new else []) + \
                ([f"{gf} gather failed"] if gf else [])
        if not known_hist and not notes:
            notes = ["no job history (purged)"]
        gathered = sum(1 for s in stats_by_day.get(k, []) if s["code"] == "GATHERED")
        tiles.append({"d": d, "label": dlabel(d), "status": st, "jobs": f"{len(ran)} / {len(exp)}" if known_hist else "–",
                      "crit": crit, "warn": row.get("warn", 0), "gathered": gathered,
                      "note": "; ".join(notes[:2]) or _dwhm_note(row)})
    # latest day with activity = "Today"
    last = max([r["start_utc"][:10] for r in runs] + [k for k in days], default=today.isoformat())
    jobs_now = {j["job_name"]: j for j in D["jobs"]}
    job_tiles = []
    for job, lbl, at, rule in JOBS:
        last_run = next((r for r in reversed(runs) if r["job_name"] == job), None)
        nxt = jobs_now.get(job, {}).get("next_run_local")
        st = "GREY"
        if last_run:
            st = "RED" if last_run["status"] != "SUCCEEDED" else "AMBER" if last_run["slow"] else "GREEN"
        job_tiles.append({"label": lbl, "status": st, "run": last_run, "next": nxt,
                          "start": f"{dlabel(ts(last_run['start_local']).date())} {hm(last_run['start_local'])}" if last_run else "–",
                          "dur": _dur(last_run["duration_s"]) if last_run else "–",
                          "median": _dur(last_run["median_s"]) if last_run and last_run["median_s"] else "–",
                          "next_txt": f"{dlabel(ts(nxt).date())} {hm(nxt)}" if nxt else "–"})
    # open items (24 h + backlog), known false positives grey
    open_items = [o for o in D["open"] if o["code"] != "BODY_NOT_ACCEPTED"]
    for o in open_items:
        o["ts_local"] = hm(o["run_ts"], LOCAL_OFFSET)
        o["detail_s"] = mask(o.get("detail"), 160)
    sev = Counter(o["severity"] for o in open_items)
    # stats, 30 days
    s_days = sorted(stats_by_day)[-30:]
    s_rows = []
    for k in s_days:
        rows = stats_by_day[k]
        g = [r for r in rows if r["code"] == "GATHERED"]
        s_rows.append({"k": k, "label": dlabel(day(k)), "gathered": len(g),
                       "skipped": sum(1 for r in rows if r["code"] in ("LOCKED", "DEFERRED_CUTOFF")),
                       "failed": sum(1 for r in rows if r["code"] == "GATHER_FAILED"),
                       "minutes": round(sum(r.get("minutes") or 0 for r in g), 1),
                       "gb": round(sum(r.get("gb") or 0 for r in g), 1),
                       "pclass": Counter(f"P{r.get('p_class')}" for r in g)})
    skipped_3 = _skipped_3_days(D["stats"])
    stats_chart = svg_bars([(str(day(r["k"]).day), r["gathered"], f"{r['label']}: {r['gathered']} gathered, "
                             f"{r['skipped']} skipped, {r['failed']} failed · {r['minutes']} min · {r['gb']} GB",
                             COL["RED"] if r["failed"] else None) for r in s_rows], label="Tables gathered per day")
    # plans + index findings of the last day, new / recurring / known
    lp = [p for p in pairs if p["d"][:10] == last and p["check_name"] != "NIGHT"]
    for p in lp:
        k3 = (p["code"], p.get("script_id"), p.get("object_name"))
        p["kind"] = "known" if p.get("is_known") == "Y" else "new" if first_seen[k3] == last else "recurring"
        p["since"] = dlabel(day(first_seen[k3]))
    findings = sorted(lp, key=lambda p: ({"CRIT": 0, "ERROR": 1, "WARN": 2}.get(p["severity"], 3),
                                         {"new": 0, "recurring": 1, "known": 2}[p["kind"]], p["code"]))
    kinds = Counter(p["kind"] for p in lp)
    # bodies
    backlog = sorted(D["backlog"], key=lambda b: -(b.get("age_days") or 0))
    # loads context
    slow_last = sorted([s for s in D["slow"] if s["d"][:10] == last], key=lambda s: -(s.get("last_min") or 0))
    dwh_day = next((r for r in data["dwh_days"] if r["dwh_day"][:10] == last), None)
    # weekly / monthly
    rep = defaultdict(list)
    for r in D["report"]:
        rep[(r["check_name"], r["code"])].append(r)
    report = [{"check": c, "code": k, "n": len(v), "when": dlabel(ts(v[0]["run_ts"]).date()),
               "detail": mask(v[0].get("detail"), 160)} for (c, k), v in sorted(rep.items())]
    snap = D["snapshot"]
    return {"tiles": tiles, "last": dlabel(day(last)), "job_tiles": job_tiles, "open": open_items, "sev": sev,
            "stats": s_rows[::-1][:14], "stats_chart": stats_chart, "skipped_3": skipped_3, "findings": findings,
            "kinds": kinds, "backlog": backlog, "backlog_old": sum(1 for b in backlog if (b.get("age_days") or 0) > 14),
            "slow": slow_last, "dwh_day": dwh_day, "report": report, "snap": snap, "unreg": D["unreg"],
            "crit_open": sev.get("CRIT", 0)}


# ---- DWH / BASE MERGE loads --------------------------------------------------------------------------------------
LOADED = ("LOADED", "LOADED_LATE")
OUTCOME = {"LOADED": "loaded", "LOADED_LATE": "loaded late", "ERROR": "error", "DID_NOT_RUN": "did not run",
           "RUNNING": "still running", "SKIPPED": "skipped", "OTHER": "other"}


def _hhmi(minutes):
    """Minutes after midnight local of the day -> HH:MI, with "+1d" past midnight."""
    if minutes is None:
        return "–"
    d, m = divmod(int(minutes), 1440)
    return f"{m // 60:02d}:{m % 60:02d}" + (f" +{d}d" if d else "")


def merge_view(data, now_utc):
    """One row per target and UTC day (ADMIN.EDPMON_DWH_TARGET_DAY). A not-loaded target is NEW when it loaded on
    every earlier day of the 7-day window (at least 3), CHRONIC when it loaded on none, RECURRING otherwise.
    Slow = over max(2 x median, median + 10 min) of its own loaded runs in the 14 days before (at least 5)."""
    rows = data.get("dwh_targets") or []
    by_day = defaultdict(dict)
    for r in rows:
        by_day[r["dwh_day"][:10]][r["target"]] = r
    days = sorted(by_day)
    if not days:
        return {"days": [], "charts": {}, "trend_n": 0}

    def prev_days(k, n):
        return [d for d in days if d < k][-n:]

    def loaded_end(d):
        e = [ts(r["loaded_at_utc"]) for r in by_day[d].values() if r.get("loaded_at_utc")]
        if not e:
            return None
        return int((max(e) + LOCAL_OFFSET - dt.datetime.combine(day(d), dt.time())).total_seconds() // 60)

    # the last 7 UTC days by calendar from the first captured day: a day without any MERGE run is shown, not skipped
    first, now_d = day(days[0]), now_utc.date()
    cal = [(now_d - dt.timedelta(days=i)).isoformat() for i in range(7) if now_d - dt.timedelta(days=i) >= first]
    out = []
    for k in cal:
        if k not in by_day:
            final = now_utc >= dt.datetime.combine(day(k), dt.time(10, 15))
            out.append({"key": k, "label": dlabel(day(k)), "status": "RED" if final else "GREY", "empty": True,
                        "targets": 0, "loaded": 0, "pct": 0, "not_loaded": 0, "new": [], "recurring": [], "chronic": [],
                        "errors": 0, "did_not_run": 0, "slow": [], "slow_n": 0, "top": [], "minutes": 0,
                        "merged_rows": 0, "first_start": "–", "last_end": "–", "batches": [], "final": final,
                        "note": "no MERGE run recorded" if final else "no MERGE run yet"})
            continue
        today, p7, p14 = by_day[k], prev_days(k, 7), prev_days(k, 14)
        new, recurring, chronic, slow = [], [], [], []
        for t, r in today.items():
            seen = [by_day[d][t] for d in p7 if t in by_day[d]]
            loaded_before = sum(1 for x in seen if x["outcome"] in LOADED)
            if r["outcome"] not in LOADED:
                streak = 1
                for d in reversed(p7):
                    x = by_day[d].get(t)
                    if x and x["outcome"] not in LOADED:
                        streak += 1
                    else:
                        break
                item = {**r, "streak": streak, "outcome_txt": OUTCOME.get(r["outcome"], r["outcome"].lower()),
                        "why_s": mask(r.get("why"), 140)}
                if len(seen) >= 3 and loaded_before == len(seen):
                    new.append(item)
                elif seen and loaded_before == 0:            # no history at all -> recurring (listed, not grey)
                    chronic.append(item)
                else:
                    recurring.append(item)
            else:
                hist = [by_day[d][t].get("ok_minutes") for d in p14
                        if t in by_day[d] and by_day[d][t]["outcome"] in LOADED and by_day[d][t].get("ok_minutes") is not None]
                med = statistics.median(hist) if len(hist) >= 5 else None
                mins = r.get("ok_minutes") or 0
                if med is not None and mins > max(2 * med, med + 10):
                    slow.append({**r, "median": med})
        n = len(today)
        loaded = sum(1 for r in today.values() if r["outcome"] in LOADED)
        late = sum(1 for r in today.values() if r["outcome"] == "LOADED_LATE")
        running = sum(1 for r in today.values() if r["outcome"] == "RUNNING")
        starts = [ts(r["first_start_utc"]) for r in today.values() if r.get("first_start_utc")]
        final = now_utc >= dt.datetime.combine(day(k), dt.time(10, 15))
        if not final and (running or loaded < n):
            status = "GREY"
        elif len(new) >= 10 or (n and loaded / n < 0.9):
            status = "RED"
        elif new or len(slow) >= 10:
            status = "AMBER"
        else:
            status = "GREEN"
        notes = ([f"{len(new)} normally loaded target{'s' if len(new) > 1 else ''} not loaded"] if new else [])
        notes += [f"{len(slow)} slow at once: contention"] if len(slow) >= 10 else \
                 [f"{len(slow)} slow MERGE{'s' if len(slow) > 1 else ''}"] if slow else []
        notes += ([f"{late} loaded late"] if late else []) + ([] if final else ["in progress (final after 11:15)"])
        batches = defaultdict(lambda: [0, 0])
        for r in today.values():
            b = "–" if r.get("batch_number") is None else str(r["batch_number"])
            batches[b][0] += 1
            batches[b][1] += 1 if r["outcome"] in LOADED else 0
        out.append({
            "key": k, "label": dlabel(day(k)), "status": status, "targets": n, "loaded": loaded,
            "pct": round(100 * loaded / n, 1) if n else 0, "not_loaded": n - loaded,
            "new": sorted(new, key=lambda r: r["target"]),
            "recurring": sorted(recurring, key=lambda r: (-r["streak"], r["target"])),
            "chronic": sorted(chronic, key=lambda r: r["target"]),
            "errors": sum(1 for r in today.values() if r["outcome"] == "ERROR"),
            "did_not_run": sum(1 for r in today.values() if r["outcome"] == "DID_NOT_RUN"),
            "slow": sorted(slow, key=lambda r: -(r.get("ok_minutes") or 0))[:15], "slow_n": len(slow),
            "top": sorted([r for r in today.values() if r["outcome"] in LOADED],
                          key=lambda r: -(r.get("ok_minutes") or 0))[:10],
            "minutes": round(sum(r.get("ok_minutes") or 0 for r in today.values())),
            "merged_rows": sum(r.get("merged_rows") or 0 for r in today.values()),
            "first_start": hm(min(starts), LOCAL_OFFSET) if starts else "–", "last_end": _hhmi(loaded_end(k)),
            "batches": sorted(batches.items(), key=lambda kv: (kv[0] == "–", kv[0].zfill(3))),
            "final": final, "note": "; ".join(notes[:2]), "empty": False,
        })
    # trends by calendar too: a day without runs is a gap (line) / an empty bar, not a skipped date
    start = max(first, now_d - dt.timedelta(days=29))
    trend = [(start + dt.timedelta(days=i)).isoformat() for i in range((now_d - start).days + 1)]
    lab = lambda d: str(day(d).day)
    pts = [(lab(d), sum(1 for r in by_day[d].values() if r["outcome"] in LOADED) if d in by_day else None,
            len(by_day[d]) if d in by_day else 0) for d in trend]
    hi = max([p[2] for p in pts] + [1])
    charts = {
        "loaded": svg_line([(x, v, f"{dlabel(day(d))}: " + (f"{v} of {n} targets loaded" if v is not None else "no MERGE run"))
                            for (x, v, n), d in zip(pts, trend)],
                           lo=0, hi=hi, ticks=(0, round(hi / 2), hi), label="Targets loaded per day",
                           status=lambda v: "GREEN" if v >= 0.9 * hi else "RED"),
        "minutes": svg_bars([(lab(d), round(sum(r.get("ok_minutes") or 0 for r in by_day[d].values())),
                              f"{dlabel(day(d))}: {round(sum(r.get('ok_minutes') or 0 for r in by_day[d].values())):,} MERGE minutes",
                              None) for d in trend], label="MERGE minutes per day"),
        "end": svg_line([(lab(d), loaded_end(d), f"{dlabel(day(d))}: last MERGE loaded {_hhmi(loaded_end(d))} local")
                         for d in trend], lo=360, hi=660, ticks=(360, 480, 540, 660), fmt=_hhmi,
                        label="Last MERGE loaded, local", status=lambda v: "GREEN" if v <= 540 else "AMBER",
                        bands=[(360, 540, "#EAFBF4"), (540, 660, "#fef6e7")]),
    }
    return {"days": out, "charts": charts, "trend_n": len(trend)}


def _job_label(j):
    return next(l for jj, l, _, _ in JOBS if jj == j)


def _dur(s):
    if s is None:
        return "–"
    return f"{s:.0f} s" if s < 90 else f"{s / 60:.0f} min"


def _dwhm_note(row):
    if row.get("accepted", 0) >= 100:
        return f"{row['accepted']} bodies accepted (one bulk action)"
    if row.get("body_changed", 0) >= 100:
        return f"{row['body_changed']} bodies changed (one bulk edit)"
    if row.get("night_slow", 0) >= 10:
        return f"{row['night_slow']} slow nights at once: contention"
    return ""


def _skipped_3_days(stats):
    by = defaultdict(set)
    for r in stats:
        if r["code"] in ("LOCKED", "DEFERRED_CUTOFF"):
            by[(r.get("owner"), r.get("object_name"))].add(day(r["d"]))
    out = []
    for k, ds in by.items():
        for d in ds:
            if d + dt.timedelta(days=1) in ds and d + dt.timedelta(days=2) in ds:
                out.append(k)
                break
    return out


# ---- page ------------------------------------------------------------------------------------------------------------
def favicon(status):
    """Tab icon: dark tile, white pulse line, and a dot in the latest night's status colour (inline SVG data URI)."""
    svg = ("<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'>"
           "<rect width='64' height='64' rx='14' fill='#1f2937'/>"
           "<polyline points='8,36 20,36 26,20 34,48 40,30 44,36 52,36' fill='none' stroke='#FFFFFF' "
           "stroke-width='5' stroke-linecap='round' stroke-linejoin='round'/>"
           f"<circle cx='50' cy='14' r='9' fill='{COL.get(status, COL['GREY'])}' stroke='#1f2937' stroke-width='3'/>"
           "</svg>")
    return "data:image/svg+xml," + urllib.parse.quote(svg)


def build(data, now_utc=None):
    now_utc = now_utc or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None, microsecond=0)
    now_local = now_utc + LOCAL_OFFSET
    L, M, G = loads_view(data, now_local), dwhm_view(data, now_utc), merge_view(data, now_utc)
    nxt_block = dt.datetime.combine(now_local.date() + dt.timedelta(days=1), dt.time(0, 0))
    loads_running = dt.time(0, 0) <= now_local.time() <= dt.time(5, 30)
    meta = data["meta"]
    return {
        "L": L, "M": M, "G": G, "OUTCOME": OUTCOME, "meta": meta, "S": data["settings"], "COL": COL, "LABEL": LABEL, "ERR": ERR, "STATE": STATE,
        "favicon": favicon(L["nights"][0]["status"] if L["nights"] else "GREY"),
        "rendered": now_local, "rendered_ms": int((now_utc - dt.datetime(1970, 1, 1)).total_seconds() * 1000),
        "loads_at": ts(meta["loads_captured_at"]), "dwhm_at": ts(meta["dwhm_captured_at"]),
        "blocking": data["blocking_now"], "loads_running": loads_running,
        "next_block": "loads running now" if loads_running else f"{dlabel(nxt_block.date())} 00:00",
        "groups_n": len({g["project_id"] for g in data["groups"]}),
        "hm": hm, "num": num, "mask": mask, "dlabel": dlabel, "ts": ts, "LOCAL_OFFSET": LOCAL_OFFSET,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--from-json", help="render from a saved data.json (no database)")
    src.add_argument("--db", action="store_true", help="read ADMIN.EDPMON_* (settings from the environment)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--write-json", help="also write the data read to this file")
    a = ap.parse_args()
    if a.db:
        import edpmon_db
        data = edpmon_db.load()
    else:
        data = json.load(open(a.from_json, encoding="utf-8"))
    if a.write_json:
        json.dump(data, open(a.write_json, "w", encoding="utf-8"), ensure_ascii=False)
    env = Environment(loader=FileSystemLoader(os.path.join(HERE, "templates")), autoescape=select_autoescape(),
                      trim_blocks=True, lstrip_blocks=True)
    html = env.get_template("index.html.j2").render(**build(data))
    tmp = a.out + ".tmp"
    open(tmp, "w", encoding="utf-8").write(html)
    os.replace(tmp, a.out)  # atomic: nginx never serves a half-written page
    print(a.out, len(html) // 1024, "KB")


if __name__ == "__main__":
    main()
