"""Pure decision logic of the project pipelines: no scheduler import, no database.
Unit-tested on any machine (tests/test_project_logic.py).

Terms
  table      an active INGESTION row of the project in ETLUSER.EDP_JOB_REGISTRY (RAW and _DELTA jobs alike)
  outcome    per table, from ETLUSER.EDP_JOB_AUDIT rows started since the launch: LOADED | FAILED | RUNNING | MISSING
  script     a base/dim row of ETLUSER.EDP_MERGE_REGISTRY whose RAW_SOURCE is a RAW table of the project
"""
from __future__ import annotations

from dataclasses import dataclass, field

LOADED, FAILED, RUNNING, MISSING = "LOADED", "FAILED", "RUNNING", "MISSING"
_AUDIT_TO_OUTCOME = {"SUCCESS": LOADED, "ERROR": FAILED, "RUNNING": RUNNING}


def norm(name: str | None) -> str:
    """RAW_SOURCE and audit names carry stray spaces and mixed case in places (the 04:00 pass uses TRIM(UPPER()))."""
    return (name or "").strip().upper()


# ---- ingestion -------------------------------------------------------------------------------------------------------

def classify_ingestion(tables: list[tuple], audit_rows: list[tuple]) -> dict[str, str]:
    """tables: (table_id, schema_name, table_name) of the project's active INGESTION rows.
    audit_rows: (table_id, run_status) of the LATEST audit row per table started since the launch (one row per table).
    Returns {"SCHEMA.TABLE": outcome}. A table without a row since the launch is MISSING."""
    latest = {int(tid): norm(status) for tid, status in audit_rows}
    out = {}
    for table_id, schema, table in tables:
        status = latest.get(int(table_id))
        out[f"{norm(schema)}.{norm(table)}"] = MISSING if status is None else _AUDIT_TO_OUTCOME.get(status, FAILED)
    return out


def ingestion_finished(outcome: dict[str, str]) -> bool:
    """The night's ingestion of the project is over when no table is RUNNING or MISSING."""
    return all(state in (LOADED, FAILED) for state in outcome.values())


# Direct launch (launch = "dataflow"): the parts come as JSON from the procedure of db/project_dags/06, one Data Flow run each.
DATAFLOW_TERMINAL = ("SUCCEEDED", "FAILED", "CANCELED", "STOPPED")


def batch_parts(doc: dict) -> list[tuple[str, list[str]]]:
    """(display_name, arguments) per part, in order. Refuses anything that is not a complete runner call, so a
    malformed answer never becomes a Data Flow run."""
    parts = doc.get("parts") or []
    if not parts:
        raise ValueError("no parts")
    out = []
    for p in parts:
        name, args = p.get("display_name"), p.get("arguments")
        if not name or not isinstance(args, list) or not all(isinstance(a, str) and a for a in args):
            raise ValueError(f"malformed part {p!r}")
        if args[:2] != ["--project", name.split("_BATCH_P")[0]] or "--part" not in args or "--process-date" not in args:
            raise ValueError(f"part {name} does not call the runner for its own project: {args}")
        out.append((name, args))
    return out


def runs_over(states: dict[str, str]) -> bool:
    """All Data Flow runs of the launch have ended (any outcome): nothing will write more audit rows."""
    return bool(states) and all(s in DATAFLOW_TERMINAL for s in states.values())


# ---- DWH scripts -----------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Script:
    script_id: int
    target: str                 # lower(trim(TARGET_TABLE)): the runner's key
    raw_source: str         # norm(RAW_SOURCE): SCHEMA.TABLE of the RAW external table it reads
    dependent_to: tuple = ()    # targets listed in DEPENDENT_TO
    run_order: int | None = None

    @staticmethod
    def from_row(script_id, target, raw_source, dependent_to, run_order) -> "Script":
        deps = tuple(sorted({d.strip().lower() for d in (dependent_to or "").replace(";", ",").split(",") if d.strip()}))
        return Script(int(script_id), (target or "").strip().lower(), norm(raw_source), deps,
                      None if run_order is None else int(run_order))


@dataclass
class Selection:
    levels: list[list[str]] = field(default_factory=list)   # targets per dependency level, run level by level
    skipped: dict[str, str] = field(default_factory=dict)   # target -> reason
    external: dict[str, list[str]] = field(default_factory=dict)   # target -> its upstreams loaded by other projects
    upstreams: dict[str, list[str]] = field(default_factory=dict)  # target -> its upstreams inside the project

    def as_xcom(self) -> dict:
        return {"levels": self.levels, "skipped": self.skipped, "external": self.external, "upstreams": self.upstreams}


def select_merges(scripts: list[Script], outcome: dict[str, str], max_levels: int,
                  others: dict[str, str] | None = None) -> Selection:
    """A script runs when its RAW source LOADED tonight and every upstream inside the project runs too.
    Upstreams outside the project are not decided here. others = {target: project} of the scripts other projects load
    (active source, not parked): those upstreams are listed per target in Selection.external, and the merge task waits
    for them (external_verdict) before it calls the runner. An upstream that no project loads (parked, inactive source)
    is left to RUN_MERGE_WITH_DEPS, which treats it as current. Levels = longest path from a script without in-project
    upstreams; ties keep RUN_ORDER, then SCRIPT_ID."""
    by_target = {s.target: s for s in scripts}
    others = others or {}
    sel = Selection()
    runs: dict[str, bool] = {}

    def decide(target: str, stack: tuple = ()) -> bool:
        if target in runs:
            return runs[target]
        if target in stack:
            sel.skipped[target] = "dependency cycle: " + " > ".join(stack + (target,))
            runs[target] = False
            return False
        s = by_target[target]
        state = outcome.get(s.raw_source, MISSING)
        if state != LOADED:
            sel.skipped[target] = f"RAW source {s.raw_source} {state}"
            runs[target] = False
            return False
        for dep in s.dependent_to:
            if dep in by_target and not decide(dep, stack + (target,)):
                sel.skipped[target] = f"upstream {dep} not loaded"
                runs[target] = False
                return False
        runs[target] = True
        return True

    for t in by_target:
        decide(t)

    level: dict[str, int] = {}

    def depth(target: str) -> int:
        if target not in level:
            ups = [d for d in by_target[target].dependent_to if d in by_target and runs.get(d)]
            level[target] = 1 + max((depth(d) for d in ups), default=-1)
        return level[target]

    chosen = [t for t, ok in runs.items() if ok]
    for t in chosen:
        ext = sorted(d for d in by_target[t].dependent_to if d not in by_target and d in others)
        if ext:
            sel.external[t] = ext
        ups = sorted(d for d in by_target[t].dependent_to if d in by_target)
        if ups:
            sel.upstreams[t] = ups
    if not chosen:
        return sel
    deepest = max(depth(t) for t in chosen)
    if deepest + 1 > max_levels:
        raise ValueError(f"the project needs {deepest + 1} dependency levels, the pipeline has {max_levels}: raise merge_levels")
    sel.levels = [[] for _ in range(max_levels)]
    order = sorted(chosen, key=lambda t: (by_target[t].run_order is None, by_target[t].run_order or 0,
                                          by_target[t].script_id))
    for t in order:
        sel.levels[depth(t)].append(t)
    return sel


def runnable(targets: list[str], upstreams: dict[str, list[str]], loaded: set[str]) -> tuple[list[str], dict[str, str]]:
    """Targets of one level whose in-project upstreams all loaded in an earlier level of this run (a failed upstream
    leaves its dependents out, as the 04:00 pass did; the other targets of the level still run)."""
    run, skipped = [], {}
    for t in targets:
        missing = [u for u in upstreams.get(t, []) if u not in loaded]
        if missing:
            skipped[t] = f"upstream {missing[0]} not loaded tonight"
        else:
            run.append(t)
    return run, skipped


# ---- upstreams of other projects (core cluster) ----------------------------------------------------------------------
# A target whose DEPENDENT_TO names a table another project loads waits until that table has a SUCCESS MERGE tonight
# (any run: project pipeline, 08:45 re-run or a manual run). Tonight = since 20:00 local of the day before the slot, the
# window the 04:00 pass used for its RAW check.

WAIT, RUN, FAIL = "WAIT", "RUN", "FAIL"


def external_verdict(states: dict[str, tuple[bool, str | None]], upstreams: list[str],
                     past_deadline: bool) -> tuple[str, str]:
    """states: upstream -> (has a SUCCESS tonight, status of its latest row tonight or None).
    RUN when every upstream loaded; FAIL when one failed tonight (latest row ERROR) or the deadline passed; else WAIT."""
    pending = []
    for u in upstreams:
        ok, last = states.get(u, (False, None))
        if ok:
            continue
        if norm(last).startswith("ERROR"):
            return FAIL, f"upstream {u} failed tonight"
        pending.append(f"{u} ({last or 'no MERGE yet'})")
    if not pending:
        return RUN, "every upstream of other projects loaded tonight"
    if past_deadline:
        return FAIL, "upstream not loaded tonight: " + ", ".join(pending)
    return WAIT, "waiting for " + ", ".join(pending)


def rerun_targets(scripts: list[Script], raw_loaded: set[str], tonight: dict[str, tuple[bool, str | None]],
                  max_levels: int) -> Selection:
    """08:45 re-run (successor of the 08:45 pass). scripts = every script the project pipelines own. Candidates: RAW source
    loaded tonight, no SUCCESS MERGE tonight, not RUNNING now. A candidate runs only when each upstream is loaded
    tonight or is itself a candidate (ordered before it); an upstream that neither loaded nor runs again keeps it
    out, as the legacy rule did (a dependent only after its upstreams succeeded tonight)."""
    known = {s.target for s in scripts}
    ok = {t for t, (done, _) in tonight.items() if done}
    todo = {s.target: s for s in scripts if s.raw_source in raw_loaded and s.target not in ok
            and norm(tonight.get(s.target, (False, None))[1]) != "RUNNING"}
    skipped: dict[str, str] = {}
    changed = True
    while changed:
        changed = False
        for t, s in list(todo.items()):
            bad = [d for d in s.dependent_to if d in known and d not in ok and d not in todo]
            if bad:
                skipped[t] = f"upstream {bad[0]} not loaded tonight"
                del todo[t]
                changed = True
    sel = select_merges(list(todo.values()), {s.raw_source: LOADED for s in todo.values()}, max_levels)
    sel.skipped.update(skipped)
    return sel


def busy_refusal(reason: str | None) -> bool:
    """RUN_MERGE_WITH_DEPS refused because the target or an upstream is being merged right now ("<t> BUSY",
    "<t> BUSY (itself)"): worth a retry. A stale-only refusal is not (nothing tonight will make it current)."""
    return " BUSY" in f" {reason or ''}"


def notify_verdict(answer: str) -> str:
    """notifyJob answers {"processId": 12345, "status": "SUCCESS", "message": "Batch started successfully.", ...}."""
    import json

    try:
        doc = json.loads(answer)
    except ValueError:
        return f"failed: not JSON: {answer[:120]!r}"
    if not isinstance(doc, dict):
        return f"failed: unexpected answer {answer[:120]!r}"
    if norm(str(doc.get("status"))) == "SUCCESS":
        return f"ok {doc.get('processId')}"
    return f"failed: {doc.get('status')} {str(doc.get('message'))[:160]}"


def as_list(pulled) -> list:
    """xcom_pull of a mapped task: one instance comes back as the bare value, several as a sequence, none as None."""
    if pulled is None:
        return []
    if isinstance(pulled, (str, dict)):
        return [pulled]
    return [p for p in pulled if p is not None]


# ---- report ----------------------------------------------------------------------------------------------------------

def report_problems(mode: str, outcome: dict[str, str], skipped: dict[str, str], merge_states: dict[str, str]) -> list[str]:
    """Everything that makes the night incomplete. Empty = the project's BASE layer is complete for tonight.
    merge_states: target -> final task state of its merge task (success | failed | upstream_failed | skipped ...)."""
    problems = [f"ingestion {t}: {s}" for t, s in sorted(outcome.items()) if s != LOADED]
    problems += [f"merge {t} skipped: {why}" for t, why in sorted(skipped.items())]
    if mode == "own":
        problems += [f"merge {t}: {s}" for t, s in sorted(merge_states.items()) if s != "success"]
    return problems


# ---- source readiness (optional per project) ---------------------------------------------------------------------------
# Some sources are rebuilt every night in place (emptied, then filled again for hours). Reading them mid-build loads a
# partial snapshot. CORE.ACCOUNT_AGING (DAILY_04:30_B) is filled branch by branch at a varying time, so an early
# read can get a fraction of its rows, which the MERGE script's own guard then refuses. The project then waits for the source before it launches its ingestion.

@dataclass(frozen=True)
class SourceReady:
    """table          OWNER.TABLE on the source system (read through the system's read-only login)
    day_column     the snapshot's business day: its newest value must be the source's today
    write_columns  row write times on the source (e.g. CREATION_DATE, LAST_UPDATE_DATE): the newest must be older
                   than quiet (the build has stopped writing)
    base_table     BASE table holding the loaded snapshot; its newest snapshot_column slice is the reference row count
    min_share      the source must have at least this share of the reference rows (same rule as the MERGE's guard)
    quiet          time since the last source write before the build counts as finished
    max_wait       after slot + max_wait the ingestion is launched anyway (the MERGE's own guard still protects BASE)
    poke           time between two checks"""
    system: str
    table: str
    day_column: str
    write_columns: tuple[str, ...]
    base_table: str
    snapshot_column: str = "LOAD_DT"
    min_share: float = 0.8
    quiet_minutes: int = 20
    max_wait_minutes: int = 390
    poke_minutes: int = 10


def source_ready_verdict(rows, max_day, last_write, source_now, base_rows, min_share, quiet_minutes):
    """(ready, reason) for one probe. Dates are naive datetimes in the source's clock (source_now = its SYSDATE)."""
    if not rows:
        return False, "source table is empty"
    if max_day is None or max_day.date() < source_now.date():
        return False, f"newest {max_day and max_day.date()} is not today ({source_now.date()}): not rebuilt yet"
    if base_rows and rows < min_share * base_rows:
        return False, f"{rows} rows < {min_share:g} x {base_rows} loaded rows: build still running"
    if last_write is not None:
        idle = (source_now - last_write).total_seconds() / 60
        if idle < quiet_minutes:
            return False, f"last write {last_write:%H:%M}, idle {idle:.0f} of {quiet_minutes} min: build still running"
    return True, f"{rows} rows, day {max_day.date()}, last write {last_write and f'{last_write:%H:%M}'}"
