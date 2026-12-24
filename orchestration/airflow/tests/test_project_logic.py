"""Unit tests of edp_project_logic.py (no Airflow, no database: runs on Windows too).

    python -m pytest tests -q
"""
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "dags"))

import edp_project_logic as logic  # noqa: E402
from edp_project_logic import FAILED, LOADED, MISSING, RUNNING, Script  # noqa: E402

TABLES = [(1, "RAW_APP_X", "A"), (2, "RAW_APP_X", "A_DELTA"), (3, "raw_app_x", "b "), (4, "RAW_APP_X", "C")]


def test_classify_maps_latest_status_and_marks_missing():
    out = logic.classify_ingestion(TABLES, [(1, "SUCCESS"), (2, "ERROR"), (3, "RUNNING")])
    assert out == {"RAW_APP_X.A": LOADED, "RAW_APP_X.A_DELTA": FAILED, "RAW_APP_X.B": RUNNING, "RAW_APP_X.C": MISSING}
    assert not logic.ingestion_finished(out)
    assert logic.ingestion_finished({"X.A": LOADED, "X.B": FAILED})


def test_unknown_audit_status_counts_as_failed():
    assert logic.classify_ingestion([(1, "S", "T")], [(1, "TERMINATED")]) == {"S.T": FAILED}


def _s(sid, target, source, deps="", order=None):
    return Script.from_row(sid, target, source, deps, order)


def test_script_row_is_normalised():
    s = _s(7, " BASE_A ", " raw_app_x.a ", "base_b; BASE_C,", 3)
    assert (s.target, s.raw_source, s.dependent_to, s.run_order) == ("base_a", "RAW_APP_X.A", ("base_b", "base_c"), 3)


def test_self_contained_project_runs_loaded_sources_only():
    scripts = [_s(1, "base_a", "RAW_APP_X.A", order=2), _s(2, "base_b", "RAW_APP_X.B", order=1),
               _s(3, "base_c", "RAW_APP_X.C")]
    outcome = {"RAW_APP_X.A": LOADED, "RAW_APP_X.B": LOADED, "RAW_APP_X.C": FAILED}
    sel = logic.select_merges(scripts, outcome, max_levels=1)
    assert sel.levels == [["base_b", "base_a"]]                  # RUN_ORDER kept inside a level
    assert sel.skipped == {"base_c": "RAW source RAW_APP_X.C FAILED"}


def test_dependent_waits_for_its_upstream_and_skips_with_it():
    scripts = [_s(1, "base_up", "RAW_APP_X.A"), _s(2, "base_down", "RAW_APP_X.B", deps="base_up"),
               _s(3, "base_other_down", "RAW_APP_X.C", deps="base_up")]
    ok = logic.select_merges(scripts, {"RAW_APP_X.A": LOADED, "RAW_APP_X.B": LOADED, "RAW_APP_X.C": LOADED}, 2)
    assert ok.levels == [["base_up"], ["base_down", "base_other_down"]]
    bad = logic.select_merges(scripts, {"RAW_APP_X.A": MISSING, "RAW_APP_X.B": LOADED, "RAW_APP_X.C": LOADED}, 2)
    assert bad.levels == []
    assert bad.skipped["base_down"] == "upstream base_up not loaded"


def test_upstream_outside_the_project_is_left_to_the_runner():
    sel = logic.select_merges([_s(1, "base_a", "RAW_APP_X.A", deps="base_contract_det")], {"RAW_APP_X.A": LOADED}, 1)
    assert sel.levels == [["base_a"]]


def test_too_few_levels_is_an_error_not_a_silent_cut():
    scripts = [_s(1, "base_up", "RAW_APP_X.A"), _s(2, "base_down", "RAW_APP_X.B", deps="base_up")]
    with pytest.raises(ValueError, match="raise merge_levels"):
        logic.select_merges(scripts, {"RAW_APP_X.A": LOADED, "RAW_APP_X.B": LOADED}, 1)


def test_cycle_is_skipped_not_looped():
    scripts = [_s(1, "base_a", "RAW_APP_X.A", deps="base_b"), _s(2, "base_b", "RAW_APP_X.B", deps="base_a")]
    sel = logic.select_merges(scripts, {"RAW_APP_X.A": LOADED, "RAW_APP_X.B": LOADED}, 2)
    assert sel.levels == [] and set(sel.skipped) == {"base_a", "base_b"}


def test_report_lists_everything_that_makes_the_night_incomplete():
    problems = logic.report_problems("own", {"X.A": LOADED, "X.B": MISSING}, {"base_b": "RAW source X.B MISSING"},
                                     {"base_a": "success", "base_c": "not loaded"})
    assert problems == ["ingestion X.B: MISSING", "merge base_b skipped: RAW source X.B MISSING", "merge base_c: not loaded"]
    assert logic.report_problems("own", {"X.A": LOADED}, {}, {"base_a": "success"}) == []


# ---- direct Data Flow launch -------------------------------------------------------------------------------------------

def _part(k, n=2, project="DAILY_03"):
    name = f"{project}_BATCH_P{k}of{n}_2026-12-15-03-00-01"
    return {"display_name": name, "arguments": ["--project", project, "--part", f"{k}/{n}", "--process-date",
                                                "2026-12-15-03-00-01", "--edp-properties-file", "edp-default-properties.json",
                                                "--threads", "3", "--max-run-minutes", "150", "--table-timeout-minutes", "150"]}


def test_batch_parts_keeps_order_and_arguments():
    parts = logic.batch_parts({"process_date": "x", "parts": [_part(1), _part(2)]})
    assert [n for n, _ in parts] == ["DAILY_03_BATCH_P1of2_2026-12-15-03-00-01", "DAILY_03_BATCH_P2of2_2026-12-15-03-00-01"]
    assert parts[1][1][3] == "2/2"


def test_batch_parts_project_with_colon():
    assert logic.batch_parts({"parts": [_part(1, 1, "DAILY_04:30_B")]})[0][1][1] == "DAILY_04:30_B"


@pytest.mark.parametrize("doc", [
    {}, {"parts": []},
    {"parts": [{"display_name": "DAILY_03_BATCH_P1of1_x", "arguments": "--project DAILY_03"}]},
    {"parts": [{"display_name": "DAILY_03_BATCH_P1of1_x", "arguments": ["--project", "DAILY_04", "--part", "1/1",
                                                                         "--process-date", "x"]}]},
    {"parts": [{"display_name": "DAILY_03_BATCH_P1of1_x", "arguments": ["--project", "DAILY_03", "--part", ""]}]},
])
def test_batch_parts_refuses_malformed(doc):
    with pytest.raises(ValueError):
        logic.batch_parts(doc)


def test_runs_over():
    assert not logic.runs_over({})
    assert not logic.runs_over({"a": "SUCCEEDED", "b": "IN_PROGRESS"})
    assert logic.runs_over({"a": "SUCCEEDED", "b": "FAILED"})


# ---- source readiness ----
from datetime import datetime as _dt  # noqa: E402

_NOW = _dt(2026, 12, 16, 4, 32)
_DAY = _dt(2026, 12, 16)


def _verdict(rows=127_000, day=_DAY, last=_dt(2026, 12, 16, 3, 5), now=_NOW, base=127_988):
    return logic.source_ready_verdict(rows, day, last, now, base, 0.8, 20)


def test_source_ready_when_full_today_and_idle():
    ready, why = _verdict()
    assert ready and "127000 rows" in why


def test_source_mid_build_is_not_ready():
    # a third of the rows are there, the build is still writing
    ready, why = _verdict(rows=46_414, last=_dt(2026, 12, 16, 4, 32))
    assert not ready and "build still running" in why


def test_source_with_enough_rows_but_still_writing_is_not_ready():
    ready, why = _verdict(rows=110_000, last=_dt(2026, 12, 16, 4, 20))
    assert not ready and "idle 12 of 20 min" in why


def test_source_not_rebuilt_today_is_not_ready():
    ready, why = _verdict(day=_dt(2026, 12, 15))
    assert not ready and "not today" in why
    assert not _verdict(day=None)[0]


def test_empty_source_is_not_ready():
    assert _verdict(rows=0) == (False, "source table is empty")


def test_without_reference_rows_only_day_and_quiet_count():
    assert _verdict(rows=10, base=0)[0]
    assert _verdict(rows=10, base=None)[0]


def test_no_write_columns_skip_the_quiet_check():
    assert _verdict(last=None)[0]


def test_boundary_share_and_quiet_are_inclusive():
    assert _verdict(rows=8, base=10)[0]                           # exactly 0.8
    assert _verdict(last=_dt(2026, 12, 16, 4, 12))[0]             # exactly 20 min idle


# ---- upstreams of other projects, level filter, re-run, notifyJob -----------------------

def test_upstreams_of_other_projects_are_listed_per_target():
    scripts = [_s(1, "base_a", "RAW_APP_X.A", deps="base_contract_det,base_parked"), _s(2, "base_b", "RAW_APP_X.B", deps="base_a")]
    others = {"base_contract_det": "DAILY_01"}                     # base_parked: no project loads it -> runner decides
    sel = logic.select_merges(scripts, {"RAW_APP_X.A": LOADED, "RAW_APP_X.B": LOADED}, 2, others)
    assert sel.levels == [["base_a"], ["base_b"]]
    assert sel.external == {"base_a": ["base_contract_det"]}
    assert sel.upstreams == {"base_b": ["base_a"]}
    assert sel.as_xcom()["external"] == {"base_a": ["base_contract_det"]}


def test_runnable_leaves_out_only_dependents_of_a_failed_upstream():
    run, held = logic.runnable(["base_b", "base_c", "base_d"], {"base_b": ["base_a"], "base_c": ["base_x"]}, {"base_a"})
    assert run == ["base_b", "base_d"]
    assert held == {"base_c": "upstream base_x not loaded tonight"}


def test_external_verdict():
    ups = ["base_u1", "base_u2"]
    assert logic.external_verdict({"base_u1": (True, "SUCCESS"), "base_u2": (True, "SKIPPED")}, ups, False)[0] == logic.RUN
    v, why = logic.external_verdict({"base_u1": (True, "SUCCESS"), "base_u2": (False, "RUNNING")}, ups, False)
    assert v == logic.WAIT and "base_u2 (RUNNING)" in why
    v, why = logic.external_verdict({"base_u1": (True, "SUCCESS")}, ups, False)
    assert v == logic.WAIT and "no MERGE yet" in why
    v, why = logic.external_verdict({"base_u2": (False, "ERROR")}, ups, False)
    assert v == logic.FAIL and why == "upstream base_u2 failed tonight"
    v, why = logic.external_verdict({"base_u1": (False, "SKIPPED")}, ups, True)
    assert v == logic.FAIL and "not loaded tonight" in why and "base_u1 (SKIPPED)" in why
    # a later SUCCESS wins over an earlier error (e.g. the BUSY retry or the re-run loaded it)
    assert logic.external_verdict({"base_u1": (True, "ERROR"), "base_u2": (True, "SUCCESS")}, ups, True)[0] == logic.RUN


def test_rerun_targets():
    scripts = [_s(1, "base_ok", "RAW_A.OK"), _s(2, "base_failed", "RAW_A.F"), _s(3, "base_dep", "RAW_A.D", deps="base_failed"),
               _s(4, "base_running", "RAW_A.R"), _s(5, "base_not_loaded", "RAW_A.N"),
               _s(6, "base_waits_on_unloaded", "RAW_A.W", deps="base_not_loaded"),
               _s(7, "base_chain", "RAW_A.C", deps="base_waits_on_unloaded")]
    raw = {"RAW_A.OK", "RAW_A.F", "RAW_A.D", "RAW_A.R", "RAW_A.W", "RAW_A.C"}
    tonight = {"base_ok": (True, "SUCCESS"), "base_failed": (False, "ERROR"), "base_dep": (False, None),
               "base_running": (False, "RUNNING"), "base_waits_on_unloaded": (False, "SKIPPED")}
    sel = logic.rerun_targets(scripts, raw, tonight, 8)
    assert [t for lvl in sel.levels for t in lvl] == ["base_failed", "base_dep"]
    assert sel.levels[0] == ["base_failed"] and sel.levels[1] == ["base_dep"]
    assert sel.upstreams == {"base_dep": ["base_failed"]}
    assert sel.skipped == {"base_waits_on_unloaded": "upstream base_not_loaded not loaded tonight",
                           "base_chain": "upstream base_waits_on_unloaded not loaded tonight"}


def test_rerun_with_nothing_to_do():
    sel = logic.rerun_targets([_s(1, "base_ok", "RAW_A.OK")], {"RAW_A.OK"}, {"base_ok": (True, "SUCCESS")}, 8)
    assert sel.levels == [] and sel.skipped == {}


def test_busy_refusal():
    assert logic.busy_refusal("Refused: base_x BUSY (itself)")
    assert logic.busy_refusal("Refused: base_up BUSY; base_old RAW_NEWER (RAW ...)")
    assert not logic.busy_refusal("Refused: stale upstream: base_up RAW_FAILED (x failed 2026-12-21 01:00 UTC)")
    assert not logic.busy_refusal("") and not logic.busy_refusal(None)


def test_notify_verdict():
    ok = '{\r\n    "processId":  12345,\r\n    "status":  "SUCCESS",\r\n    "message":  "Batch started successfully.",\r\n    "jobName":  "base_x"\r\n}'
    assert logic.notify_verdict(ok) == "ok 12345"
    assert logic.notify_verdict('{"status": "FAILED", "message": "job unknown"}') == "failed: FAILED job unknown"
    assert logic.notify_verdict("<html>502</html>").startswith("failed: not JSON")
    assert logic.notify_verdict("[1]").startswith("failed: unexpected answer")


def test_as_list_normalises_mapped_xcom():
    assert logic.as_list(None) == [] and logic.as_list("base_a") == ["base_a"] and logic.as_list({"a": 1}) == [{"a": 1}]
    assert logic.as_list(["base_a", None, "base_b"]) == ["base_a", "base_b"]
