"""Renderer and DB-reader tests on a small synthetic data set (no database, no PROD data)."""
import datetime as dt
import decimal
import os
import re
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
import edpmon_db  # noqa: E402
import edpmon_render as R  # noqa: E402

NOW_UTC = dt.datetime(2026, 11, 28, 14, 0)  # 15:00 local, Saturday


def night(d, status="GREEN", eff=2065, exp=2068, **kw):
    r = {"night": f"{d}T00:00:00", "state": "FINAL", "expected": exp, "no_audit": 2, "not_onboarded": 0,
         "batch_ok": eff - 1, "effective": eff, "auto_reloaded": 1, "rerun": 0, "missed": exp - eff,
         "commit_errors": 1, "blocking": 0, "last_load_end": f"{d}T04:58:00", "last_load_hhmi": "04:58",
         "end_0100": f"{d}T01:59:00", "max_part_min": 110, "effective_pct": round(100 * eff / exp, 2),
         "status": status}
    r.update(kw)
    return r


@pytest.fixture
def data():
    days = [f"2026-11-{d:02d}" for d in range(19, 29)]
    nights = [night(d) for d in days]
    nights[0] = night(days[0], "RED", 1995, 2066, status_reason="effective below 97 %")
    items = [{"night": f"{d}T00:00:00", "item_type": "MISSED", "project_id": "G1", "table_id": 1, "table_name": "T1",
              "state": "MISSED", "error_type": "LOGIN", "error_text": "Login failed password=secret123 x",
              "missed_streak": i + 1} for i, d in enumerate(days)]
    groups = [{"night": f"{d}T00:00:00", "project_id": "G1", "block_hhmi": "01:00", "expected": 10, "batch_ok": 9,
               "effective": 9, "missed": 1, "first_start": f"{d}T01:06:00", "last_end": f"{d}T01:59:00",
               "max_part_min": 53} for d in days]
    jobruns = []
    for i, d in enumerate(days):
        for job, hh, dur in (("DWHM_DAILY_CHECK", "10:00", 5), ("DWHM_DAILY_STATS", "10:30", 1000),
                             ("DWHM_DAILY_PLANS", "18:30", 2400)):
            if d == "2026-11-28" and job == "DWHM_DAILY_PLANS":
                continue
            jobruns.append({"log_id": len(jobruns), "job_name": job, "start_utc": f"{d}T{hh}:00",
                            "start_local": f"{d}T{hh}:00", "status": "SUCCEEDED", "duration_s": dur})
    return {
        "meta": {"loads_captured_at": "2026-11-28T15:00:00", "dwhm_captured_at": "2026-11-28T15:00:02",
                 "mode": None, "capture_log": {"ok": True, "seconds": 2.2, "at": "2026-11-28T15:00:00"}},
        "settings": {"green_pct": 99.5, "red_pct": 97, "part_warn_min": 150, "part_kill_min": 180,
                     "red_last_end": "06:00", "target_last_end": "05:30", "commit_warn": 7, "late_0100": "02:10"},
        "nights": nights, "groups": groups, "parts": [], "items": items, "blocking_now": [],
        "dwh_days": [{"dwh_day": f"{d}T00:00:00", "targets": 667, "loaded": 612, "final": "Y",
                      "last_end_utc": f"{d}T06:30:00", "ok_minutes": 1400} for d in days],
        "dwhm": {"days": [{"d": f"{d}T00:00:00", "crit": 0, "warn": 3, "gather_failed": 0} for d in days],
                 "codes": [], "pairs": [{"d": "2026-11-28T00:00:00", "check_name": "PLAN", "severity": "WARN",
                                         "code": "PLAN_LOST_IDX", "script_id": 9, "object_name": "X", "is_known": "N"}],
                 "open": [], "stats": [{"d": f"{d}T00:00:00", "code": "GATHERED", "minutes": 1.5, "gb": 2.0,
                                        "p_class": 3} for d in days],
                 "slow": [], "backlog": [{"script_id": 1, "target_table": "X", "owner": "B", "age_days": 20}],
                 "report": [], "jobruns": jobruns, "jobs": [], "snapshot": {"never_analysed": 0, "distinct_tables": 1,
                                                                             "active_indexes": 1, "unreg_all": 0,
                                                                             "unreg_not_parked": 0}, "unreg": []},
    }


def render(data):
    from jinja2 import Environment, FileSystemLoader, select_autoescape
    env = Environment(loader=FileSystemLoader(os.path.join(os.path.dirname(R.__file__), "templates")),
                      autoescape=select_autoescape(), trim_blocks=True, lstrip_blocks=True)
    return env.get_template("index.html.j2").render(**R.build(data, NOW_UTC))


def test_page_self_contained_and_complete(data):
    html = render(data)
    assert "<title>EDP Status</title>" in html
    assert not re.search(r"""(src|href)=["']https?://""", html), "the page must load nothing from outside"
    assert ">None<" not in html and "undefined" not in html
    for tab in ("overview", "loads", "dwhm", "defs"):
        assert f'id="{tab}"' in html


def test_status_is_text_not_only_colour(data):
    html = render(data)
    assert "On track" in html and "Action" in html


def test_error_text_masked(data):
    html = render(data)
    assert "secret123" not in html and "password=***" in html


def test_night_tiles_and_trend(data):
    v = R.build(data, NOW_UTC)
    assert [n["key"] for n in v["L"]["nights"]][0] == "2026-11-28" and len(v["L"]["nights"]) == 7
    flag = next(f for f in v["L"]["nights"][0]["flags"] if f[0].startswith("tables missed"))
    assert flag[3] == "GREY"      # a long, known streak is grey, not amber


def test_dwhm_tiles(data):
    tiles = {t["d"].isoformat(): t for t in R.build(data, NOW_UTC)["M"]["tiles"]}
    assert tiles["2026-11-28"]["jobs"] == "2 / 2"            # the 18:30 UTC plan job is not due yet at 14:00 UTC
    assert tiles["2026-11-28"]["status"] == "AMBER"          # a new PLAN_LOST_IDX pair that day
    assert tiles["2026-11-27"]["status"] == "GREEN"


def test_missing_job_is_red(data):
    data["dwhm"]["jobruns"] = [r for r in data["dwhm"]["jobruns"]
                               if not (r["job_name"] == "DWHM_DAILY_STATS" and r["start_utc"].startswith("2026-11-27"))]
    tiles = {t["d"].isoformat(): t for t in R.build(data, NOW_UTC)["M"]["tiles"]}
    assert tiles["2026-11-27"]["status"] == "RED" and "Statistics missing" in tiles["2026-11-27"]["note"]


def test_tab_icon_inline_with_status_colour(data):
    html = render(data)
    m = re.search(r'<link rel="icon" type="image/svg\+xml" href="(data:image/svg\+xml,[^"]+)">', html)
    assert m, "inline SVG tab icon missing"
    assert "%2316a34a" in m.group(1)                  # latest night GREEN -> green dot
    data["nights"][-1]["status"] = "RED"              # make the newest night red
    assert "%23dc2626" in R.favicon(R.build(data, NOW_UTC)["L"]["nights"][0]["status"])


def test_failed_capture_banner(data):
    data["meta"]["capture_log"] = {"ok": False, "seconds": None, "at": "2026-11-28T14:45:00"}
    assert "The last capture failed at 14:45" in render(data)


def test_db_value_conversion():
    assert edpmon_db.value(dt.datetime(2026, 11, 28, 4, 58, 7, 123)) == "2026-11-28T04:58:07"
    assert edpmon_db.value(decimal.Decimal("2065")) == 2065
    assert edpmon_db.value(decimal.Decimal("99.85")) == 99.85


def test_to_data_shape():
    rows = {k: [] for k in edpmon_db.Q}
    rows["settings"] = [{"name": "GREEN_PCT", "value": "99.5"}, {"name": "COMMIT_WARN", "value": "7"},
                        {"name": "LATE_0100", "value": "02:10"}]
    rows["capture"] = [{"started_at": "2026-11-28T15:00:00", "status": "ERROR", "seconds": 1.0}]
    d = edpmon_db.to_data(lambda n: rows[n])
    assert d["settings"] == {"green_pct": 99.5, "commit_warn": 7, "late_0100": "02:10", "target_last_end": "05:30"}
    assert d["meta"]["capture_log"]["ok"] is False and d["meta"]["mode"] is None
    assert set(d["dwhm"]) >= {"days", "pairs", "jobruns", "snapshot", "unreg"}


def test_queries_are_selects_on_admin_edpmon_only():
    for name, sql in edpmon_db.Q.items():
        s = " ".join(sql.split()).lower()
        assert s.startswith("select"), name
        assert not re.search(r"\b(insert|update|delete|merge|create|drop|alter|grant)\b", s), name
        assert set(re.findall(r"from (admin\.\w+)", s)) <= {t for t in re.findall(r"admin\.edpmon_\w+", s)}, name


# ---- MERGE loads ---------------------------------------------------------------------------------------------------
def merge_rows(days, today_outcome_c="DID_NOT_RUN", slow_d=60):
    rows = []
    for i, d in enumerate(days):
        last = i == len(days) - 1
        for t, outcome, mins in (("a_always", "LOADED", 2.0),
                                 ("b_chronic", "DID_NOT_RUN", None),
                                 ("c_new", today_outcome_c if last else "LOADED", 3.0),
                                 ("d_slow", "LOADED", slow_d if last else 5.0)):
            rows.append({"dwh_day": f"{d}T00:00:00", "target": t, "outcome": outcome, "ok_minutes": mins,
                         "merged_rows": 10, "first_start_utc": f"{d}T03:00:00",
                         "loaded_at_utc": f"{d}T06:00:00" if outcome.startswith("LOADED") else None,
                         "why": "Pipeline exceeded maximum duration." if outcome == "DID_NOT_RUN" else None})
    return rows


def test_merge_new_known_and_slow(data):
    days = [f"2026-11-{d:02d}" for d in range(19, 28)]
    data["dwh_targets"] = merge_rows(days)
    gd = {g["key"]: g for g in R.build(data, NOW_UTC)["G"]["days"]}
    g = gd["2026-11-27"]
    assert g["loaded"] == 2 and g["targets"] == 4
    assert [r["target"] for r in g["new"]] == ["c_new"]
    assert [r["target"] for r in g["chronic"]] == ["b_chronic"] and g["chronic"][0]["streak"] == 8
    assert [r["target"] for r in g["slow"]] == ["d_slow"]
    assert g["status"] == "RED"                       # 2 of 4 loaded (< 90 %) beats "1 new" (amber)
    assert g["last_end"] == "07:00"                   # 06:00 UTC = 07:00 local


def test_merge_green_when_only_known_missing(data):
    days = [f"2026-11-{d:02d}" for d in range(19, 28)]
    rows = [r for r in merge_rows(days, today_outcome_c="LOADED", slow_d=5.0)]
    rows += [{**r, "target": f"x{i}_{r['target']}"} for i in range(30) for r in rows if r["target"] == "a_always"]
    data["dwh_targets"] = rows
    g = {g["key"]: g for g in R.build(data, NOW_UTC)["G"]["days"]}["2026-11-27"]
    assert not g["new"] and len(g["chronic"]) == 1 and g["status"] == "GREEN"


def test_merge_day_without_runs_is_shown_red(data):
    days = [f"2026-11-{d:02d}" for d in range(19, 28) if d != 25]          # no MERGE run at all on 25-11
    data["dwh_targets"] = merge_rows(days)
    v = R.build(data, NOW_UTC)["G"]
    keys = [g["key"] for g in v["days"]]
    assert keys == ["2026-11-28", "2026-11-27", "2026-11-26", "2026-11-25", "2026-11-24", "2026-11-23", "2026-11-22"]
    gd = {g["key"]: g for g in v["days"]}
    assert gd["2026-11-25"]["empty"] and gd["2026-11-25"]["status"] == "RED"
    assert gd["2026-11-28"]["empty"] and gd["2026-11-28"]["status"] == "RED"    # 14:00 UTC: final, nothing ran
    early = {g["key"]: g for g in R.build(data, dt.datetime(2026, 11, 28, 8, 0))["G"]["days"]}
    assert early["2026-11-28"]["status"] == "GREY"                              # before 10:15 UTC: not yet
    html = render(data)
    assert "No MERGE run was recorded for this day" in html


def test_merge_first_day_failure_is_listed_not_hidden(data):
    days = [f"2026-11-{d:02d}" for d in range(19, 28)]
    rows = merge_rows(days, today_outcome_c="LOADED", slow_d=5.0)
    rows.append({"dwh_day": "2026-11-27T00:00:00", "target": "e_brand_new", "outcome": "ERROR", "ok_minutes": None,
                 "merged_rows": None, "first_start_utc": "2026-11-27T01:00:00", "loaded_at_utc": None, "why": "ORA-00942"})
    data["dwh_targets"] = rows
    g = {g["key"]: g for g in R.build(data, NOW_UTC)["G"]["days"]}["2026-11-27"]
    assert [r["target"] for r in g["recurring"]] == ["e_brand_new"] and not g["new"]


def test_merge_day_in_progress_is_grey_and_end_past_midnight(data):
    days = [f"2026-11-{d:02d}" for d in range(20, 29)]
    rows = merge_rows(days, today_outcome_c="RUNNING")
    for r in rows:
        if r["dwh_day"].startswith("2026-11-27") and r["target"] == "a_always":
            r["loaded_at_utc"] = "2026-11-28T01:30:00"
    data["dwh_targets"] = rows
    gd = {g["key"]: g for g in R.build(data, dt.datetime(2026, 11, 28, 8, 0))["G"]["days"]}
    assert gd["2026-11-28"]["status"] == "GREY"       # 08:00 UTC: runs still going, final only after 10:15 UTC
    assert gd["2026-11-27"]["last_end"] == "02:30 +1d"


def test_merge_tab_rendered(data):
    data["dwh_targets"] = merge_rows([f"2026-11-{d:02d}" for d in range(19, 28)])
    html = render(data)
    assert 'data-tab="merge"' in html and 'id="merge"' in html and "DWH / BASE MERGE loads" in html
    assert "c_new" in html and 'class="pill p-a">new' in html


def test_data_sources_tab_names_every_store_table_the_reader_reads(data):
    html = render(data)
    assert 'data-tab="arch"' in html and 'id="arch"' in html and "Where the figures come from" in html
    arch = html[html.index('<section class="tab" id="arch">'):]
    arch = arch[:arch.index("</section>")]
    read = set(re.findall(r"admin\.(edpmon_[a-z_]+)", " ".join(edpmon_db.Q.values())))
    shown = {t.lower() for t in re.findall(r"EDPMON_[A-Z_]+", arch)}
    views = {t for t in read if t.endswith("_v")}
    assert "views EDPMON_DWHM_*_V" in arch and all(t.startswith("edpmon_dwhm_") for t in views)
    missing = sorted(read - views - shown)
    assert not missing, f"store tables the page reads but the Data sources tab does not name: {missing}"
    assert "target end 05:30" in arch                                           # timeline label from the settings



def test_batchrunner_tab_static_and_self_contained(data):
    html = render(data)
    assert 'data-tab="batchrunner"' in html and 'id="batchrunner"' in html
    tab = html[html.index('<section class="tab" id="batchrunner">'):]
    tab = tab[:tab.index("</section>")]
    assert tab.count('<svg class="sq"') == 2 and "<script" not in tab
    assert not re.search(r"""(src|href)=["']https?://""", tab)
    ids = re.findall(r'<marker id="([^"]+)"', html)
    assert len(ids) == len(set(ids)), "marker ids must be unique on the page"


@pytest.mark.parametrize("end", ["06:15", "5:30", "23:30", "", None, "missing"])
def test_data_sources_timeline_tolerates_odd_target_end(data, end):
    if end == "missing":
        del data["settings"]["target_last_end"]
    else:
        data["settings"]["target_last_end"] = end
    html = render(data)
    svg = re.search(r'<svg class="tl".*?</svg>', html, re.S).group(0)
    for x, w in re.findall(r'<rect x="([-\d.]+)" y="\d+" width="([-\d.]+)"', svg):
        assert float(w) > 0 and 0 <= float(x) and float(x) + float(w) <= 1200
    for x in re.findall(r'\sx[12]?="([-\d.]+)"', svg):
        assert 0 <= float(x) <= 1200
    assert "target end " in svg


def test_timeline_css_does_not_touch_the_tiles(data):
    css = render(data).split("<style>")[1].split("</style>")[0]
    # ".tl" is also the last-load line of the Overview tiles: timeline rules must be scoped to svg.tl
    assert not re.findall(r"(?:^|[}\s,])\.tl[\s{]", css.replace(".tile .tl", ""))


def test_loads_missed_list_capped_with_summary(data):
    many = [{"night": "2026-11-28T00:00:00", "item_type": "MISSED", "project_id": f"G{i % 3}", "table_id": 100 + i,
             "table_name": f"T{i}", "state": "NOT_STARTED", "missed_streak": 1} for i in range(120)]
    data["items"] += many
    html = render(data)
    assert "showing 50 of 121" in html
    n = R.build(data, NOW_UTC)["L"]["nights"][0]
    assert sum(m["n"] for m in n["missed_summary"]) == 121 and n["missed_summary"][0]["n"] == 40
    many[0]["error_type"] = "NEW_TYPE"                # a type added to ADMIN.EDPMON_ERROR_TYPE later
    assert ("G0", "new_type", 1) in [(m["project_id"], m["why"], m["n"]) for m in R._missed_summary(many)]


def test_reader_renders_without_the_merge_table(monkeypatch, data):
    class DbError(Exception):
        pass

    def rows(cursor, sql):
        if "edpmon_dwh_target_day" in sql or "edpmon_night_item" in sql:
            raise DbError("ORA-00942: table or view does not exist")
        return []
    monkeypatch.setattr(edpmon_db, "rows", rows)
    assert edpmon_db.fetch(None, "dwh_targets") == []        # step 10 not run yet (or rolled back): no MERGE rows
    with pytest.raises(DbError):
        edpmon_db.fetch(None, "items")                         # a missing base table still fails the render
    monkeypatch.setattr(edpmon_db, "rows", lambda c, s: (_ for _ in ()).throw(DbError("ORA-03113: end-of-file")))
    with pytest.raises(DbError):
        edpmon_db.fetch(None, "dwh_targets")                   # only ORA-00942 is tolerated
    data.pop("dwh_targets", None)
    assert R.build(data, NOW_UTC)["G"]["days"] == []
    html = render(data)
    assert 'id="merge"' in html and html.count("No MERGE runs captured yet") == 2 and "Targets loaded per day" not in html
