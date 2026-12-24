"""One cycle for one table: window bound, Phase A, diff, Phase B, changes, new snapshot."""
from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pandas as pd

from . import state
from .config import TableConfig
from .source import KEY_SEP, Source
from .store import Store

log = logging.getLogger(__name__)
OP_NEW, OP_CHANGED = "I", "U"     # I = key not in the snapshot yet, U = row hash changed
# A table's lock expires just after the Airflow task limit (execution_timeout 12 min in edp_realtime_pilot): a
# task killed at the limit leaves its lock behind, and the next cycle (15 min later) must be able to take it over.
# A task cannot outlive the limit, so two cycles of one table never overlap.
LOCK_MINUTES = 12.5


@dataclass
class CycleResult:
    table: str
    status: str                   # OK | DRY_RUN | SKIPPED_LOCKED | ERROR
    cycle_id: str
    mode: str = ""                # window | full | bootstrap
    lo: str | None = None
    rows_a: int = 0
    new: int = 0
    changed: int = 0
    rows_b: int = 0
    missing_b: int = 0            # keys gone between Phase A and B (deleted; ignored)
    deferred: int = 0             # new/changed keys over phase_b_max, fetched in the next cycles
    columns_changed: bool = False # the source column list differs from the last committed cycle's
    read_only_txn: bool | None = None
    seconds: float = 0.0
    error: str | None = None


def cycle_id(now_utc: datetime) -> str:
    return now_utc.strftime("%Y%m%dT%H%M%SZ")


def window_bound(t: TableConfig, snap: state.Snapshot, source: Source, src_now: datetime) -> tuple[str, object]:
    """(mode, lo) for this cycle; lo None = read the whole table.
    While rows are deferred, the window reaches back to the bound of the cycle that deferred them (pending_lo)."""
    mode, lo = _normal_bound(t, snap, source, src_now)
    if mode == "full" or "pending_lo" not in snap.meta:
        return mode, lo
    p = snap.meta["pending_lo"]
    if p is None or lo is None:
        return mode, None
    return mode, min(lo, int(p) if t.window.kind == "key_range" else datetime.fromisoformat(p))


def _normal_bound(t: TableConfig, snap: state.Snapshot, source: Source, src_now: datetime) -> tuple[str, object]:
    w, meta = t.window, snap.meta
    if w.kind == "full":
        return "full", None
    if w.full_every_minutes:
        last = meta.get("last_full_read")
        if last is None or src_now - datetime.fromisoformat(last) >= timedelta(minutes=w.full_every_minutes):
            return "full", None
    if w.kind == "stamp":
        if snap.empty:
            return "bootstrap", src_now - timedelta(hours=t.bootstrap_hours)
        return "window", datetime.fromisoformat(meta["read_time"]) - timedelta(minutes=w.overlap_minutes)
    if w.kind == "created":
        return ("bootstrap" if snap.empty else "window"), src_now - timedelta(days=w.days)
    if w.kind == "key_range":
        top = meta.get("max_key")
        if top is None:
            top = source.max_key(t)
        return ("bootstrap" if snap.empty else "window"), (None if top is None else int(top) - w.keys_back)
    raise ValueError(w.kind)


def diff(snapshot: pd.DataFrame, current: pd.DataFrame) -> tuple[list[str], list[str]]:
    """New and changed keys of Phase A against the snapshot. Keys missing from Phase A are left alone."""
    cur = current.drop_duplicates("KEY", keep="last")
    m = cur.merge(snapshot, on="KEY", how="left", suffixes=("", "_OLD"))
    new = m.loc[m["HASH_OLD"].isna(), "KEY"].tolist()
    changed = m.loc[m["HASH_OLD"].notna() & (m["HASH"] != m["HASH_OLD"]), "KEY"].tolist()
    return new, changed


def _max_key(keys: pd.Series) -> int | None:
    if keys.empty:
        return None
    return int(max(Decimal(k.split(KEY_SEP)[0]) for k in keys))


def run_table(t: TableConfig, source: Source, store: Store, *, now_utc: datetime | None = None,
              dry_run: bool = False, lock_minutes: float = LOCK_MINUTES) -> CycleResult:
    now_utc = now_utc or datetime.now(timezone.utc)
    cid, started = cycle_id(now_utc), time.monotonic()
    res = CycleResult(table=t.fqn, status="OK", cycle_id=cid)
    lock = f"{state.base(t)}/LOCK.json"
    if not dry_run and not _acquire(store, lock, cid, now_utc, lock_minutes):
        res.status = "SKIPPED_LOCKED"
        held = store.read(lock)
        res.error = f"lock held: {held.decode(errors='replace')}" if held else None
        _write_metrics(store, t, res)             # a skipped cycle must be visible in the metrics too
        return res
    try:
        snap = state.load(store, t)
        src_now = source.now()
        res.read_only_txn = getattr(source, "read_only_txn", None)
        res.mode, lo = window_bound(t, snap, source, src_now)
        res.lo = None if lo is None else str(lo)

        a = source.phase_a(t, lo)
        res.rows_a = len(a)
        new, changed = diff(snap.keys, a)
        res.new, res.changed = len(new), len(changed)
        if dry_run:
            res.status = "DRY_RUN"
            return res
        if snap.empty and not t.bootstrap_emit:   # first cycle records the snapshot only; BASE already has the rows
            new, changed = [], []

        # source column definitions: stored with the change file (apply adds new columns to LIVE from them)
        cols = [asdict(c) for c in source.columns(t)] if hasattr(source, "columns") else None
        names = [c["name"] for c in cols] if cols is not None else None
        if names is not None and snap.meta.get("columns") not in (None, names):
            res.columns_changed = True             # every row hash changes: the whole window comes back as changed
            log.warning("%s: source columns changed (%d -> %d)", t.fqn, len(snap.meta["columns"]), len(names))

        todo = new + changed                       # new keys first
        if len(todo) > t.phase_b_max:              # the rest keeps its old snapshot entry and comes back next cycle
            res.deferred = len(todo) - t.phase_b_max
            todo = todo[:t.phase_b_max]
        b = source.phase_b(t, todo) if todo else pd.DataFrame()
        res.rows_b = len(b)
        res.missing_b = len(todo) - res.rows_b     # only keys that went to Phase B
        if len(b):
            newset = set(new)
            b = b.assign(EDP_RT_OP=[OP_NEW if k in newset else OP_CHANGED for k in b["KEY"]],
                         EDP_RT_CYCLE_ID=cid, EDP_RT_READ_TIME=pd.Timestamp(src_now))
            store.write(f"{state.base(t)}/changes/cycle={cid}/part-0.parquet",
                        state.to_parquet(b.rename(columns={"HASH": "EDP_RT_HASH"}).drop(columns=["KEY"]), cols))

        # new snapshot: Phase B hash for the rows just written, Phase A hash for the rest of the window.
        # Keys found in Phase A but not fetched in Phase B (gone, or deferred by the cap) keep their old entry,
        # so the next cycle tries them again.
        missing = set(new + changed) - set(b["KEY"] if len(b) else [])
        upd = pd.concat([a[["KEY", "HASH"]], b[["KEY", "HASH"]] if len(b) else None], ignore_index=True)
        upd = upd[~upd["KEY"].isin(missing)]
        keys = pd.concat([snap.keys, upd], ignore_index=True).drop_duplicates("KEY", keep="last")
        meta = dict(snap.meta, table=t.fqn, read_time=src_now.isoformat(), window=asdict(t.window))
        if names is not None:
            meta["columns"] = names
        if res.deferred:                           # deferred rows must stay inside the next windows until fetched
            if res.mode != "full":                 # a full read is repeated instead (last_full_read stays)
                meta["pending_lo"] = lo.isoformat() if isinstance(lo, datetime) else lo
        else:
            meta.pop("pending_lo", None)
            if res.mode == "full":
                meta["last_full_read"] = src_now.isoformat()
        if t.window.kind == "key_range":
            tops = [x for x in (_max_key(a["KEY"]), meta.get("max_key")) if x is not None]
            meta["max_key"] = max(tops) if tops else None
            if lo is not None and not t.window.full_every_minutes:   # keys below the window cannot enter it again
                keys = keys[pd.to_numeric(keys["KEY"], errors="coerce") > lo]
        state.save(store, t, state.Snapshot(keys=keys, meta=meta), cid)
        return res
    except Exception as e:  # one table's failure must not stop the others
        log.exception("%s: cycle %s failed", t.fqn, cid)
        res.status, res.error = "ERROR", f"{type(e).__name__}: {e}"
        return res
    finally:
        res.seconds = round(time.monotonic() - started, 2)
        if not dry_run:
            _write_metrics(store, t, res)
            store.delete(lock)


def _write_metrics(store: Store, t: TableConfig, res: CycleResult) -> None:
    store.write(f"{state.base(t)}/metrics/{res.cycle_id[:8]}/{res.cycle_id}.json", json.dumps(asdict(res), indent=1).encode())


def _acquire(store: Store, path: str, cid: str, now_utc: datetime, minutes: float) -> bool:
    body = json.dumps({"cycle_id": cid, "expires": (now_utc + timedelta(minutes=minutes)).isoformat()}).encode()
    if store.create_exclusive(path, body):
        return True
    held = store.read(path)
    try:
        expired = held is None or datetime.fromisoformat(json.loads(held)["expires"]) < now_utc
    except (ValueError, KeyError):
        expired = True
    if expired:                                   # a crashed run left its lock behind
        store.delete(path)
        return store.create_exclusive(path, body)
    return False
