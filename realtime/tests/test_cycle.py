from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow.parquet as pq
import pytest

from conftest import FakeSource, table
from edp_realtime import state
from edp_realtime.cycle import run_table

T0 = datetime(2026, 11, 13, 10, 0)                      # source clock
U0 = datetime(2026, 11, 13, 7, 0, tzinfo=timezone.utc)  # cycle clock


def changes(store, t, cid):
    data = store.read(f"{state.base(t)}/changes/cycle={cid}/part-0.parquet")
    return None if data is None else pq.read_table(io.BytesIO(data)).to_pandas()


def cycle(t, src, store, minutes=0, **kw):
    src._now = T0 + timedelta(minutes=minutes)
    return run_table(t, src, store, now_utc=U0 + timedelta(minutes=minutes), **kw)


def rows_created(n, created=T0 - timedelta(days=1)):
    return {(i,): {"ID": i, "V": f"v{i}", "CREATED": created} for i in range(1, n + 1)}


# --- bootstrap, steady state, inserts, updates --------------------------------------------------------

def test_bootstrap_emits_window_then_nothing(store):
    t = table("created", "CREATED", days=30)
    src = FakeSource(rows_created(3), T0)
    r = cycle(t, src, store)
    assert (r.status, r.mode, r.new, r.changed, r.rows_b) == ("OK", "bootstrap", 3, 0, 3)
    assert sorted(changes(store, t, r.cycle_id)["EDP_RT_OP"]) == ["I", "I", "I"]
    r2 = cycle(t, src, store, 15)
    assert (r2.mode, r2.new, r2.changed, r2.rows_b) == ("window", 0, 0, 0)
    assert changes(store, t, r2.cycle_id) is None


def test_insert_and_update_inside_window(store):
    t = table("created", "CREATED", days=30)
    src = FakeSource(rows_created(2), T0)
    cycle(t, src, store)
    src.rows[(1,)]["V"] = "changed"
    src.rows[(3,)] = {"ID": 3, "V": "new", "CREATED": T0}
    r = cycle(t, src, store, 15)
    ch = changes(store, t, r.cycle_id).set_index("ID")
    assert (r.new, r.changed) == (1, 1)
    assert ch.loc[1, "EDP_RT_OP"] == "U" and ch.loc[1, "V"] == "changed"
    assert ch.loc[3, "EDP_RT_OP"] == "I"


def test_update_outside_window_is_not_seen(store):
    """Documented gap: the nightly batch corrects it."""
    t = table("created", "CREATED", days=30)
    src = FakeSource({(1,): {"ID": 1, "V": "a", "CREATED": T0 - timedelta(days=400)}}, T0)
    cycle(t, src, store)
    src.rows[(1,)]["V"] = "b"
    r = cycle(t, src, store, 15)
    assert (r.rows_a, r.changed) == (0, 0)


def test_overlap_reread_does_not_emit_twice(store):
    t = table("stamp", "STAMP", overlap_minutes=60)
    src = FakeSource({(1,): {"ID": 1, "V": "a", "STAMP": T0 - timedelta(hours=2)}}, T0)
    cycle(t, src, store)                                            # bootstrap: last 24 h
    src.rows[(1,)].update(V="b", STAMP=T0 + timedelta(minutes=5))
    r1 = cycle(t, src, store, 15)
    r2 = cycle(t, src, store, 30)                                   # row still inside the 60-min overlap
    assert (r1.changed, r2.rows_a, r2.changed) == (1, 1, 0)


def test_stamp_bound_is_last_read_minus_overlap(store):
    t = table("stamp", "STAMP", overlap_minutes=60)
    src = FakeSource({}, T0)
    cycle(t, src, store)
    cycle(t, src, store, 15)
    assert src.a_bounds == [T0 - timedelta(hours=24), T0 - timedelta(minutes=60)]


# --- Phase A / Phase B races, deletes --------------------------------------------------------------------

def test_phase_b_newer_than_phase_a_converges(store):
    t = table("created", "CREATED", days=30)
    src = FakeSource(rows_created(1), T0)
    cycle(t, src, store)
    src.rows[(1,)]["V"] = "b"
    src.before_b = lambda rows: rows[(1,)].update(V="c")            # changes again between A and B
    r = cycle(t, src, store, 15)
    assert changes(store, t, r.cycle_id).loc[0, "V"] == "c"
    src.before_b = None
    assert cycle(t, src, store, 30).changed == 0                    # snapshot holds the Phase B hash


def test_row_deleted_between_phases_is_ignored_and_retried(store):
    t = table("created", "CREATED", days=30)
    src = FakeSource(rows_created(1), T0)
    cycle(t, src, store)
    src.rows[(2,)] = {"ID": 2, "V": "x", "CREATED": T0}
    src.before_b = lambda rows: rows.pop((2,))
    r = cycle(t, src, store, 15)
    assert (r.new, r.rows_b, r.missing_b) == (1, 0, 1)
    assert "2" not in set(state.load(store, t).keys["KEY"])


def test_delete_at_source_is_ignored(store):
    t = table("full")
    src = FakeSource(rows_created(2), T0)
    cycle(t, src, store)
    src.rows.pop((2,))
    r = cycle(t, src, store, 15)
    assert (r.new, r.changed) == (0, 0)
    assert {"1", "2"} <= set(state.load(store, t).keys["KEY"])       # no delete is emitted or recorded


# --- key range ------------------------------------------------------------------------------------------

def test_key_range_bound_max_key_and_pruning(store):
    t = table("key_range", "ID", keys_back=10)
    src = FakeSource({(i,): {"ID": i, "V": "a"} for i in range(1, 101)}, T0)
    r = cycle(t, src, store)
    assert src.a_bounds[0] == 90 and r.rows_a == 10
    snap = state.load(store, t)
    assert snap.meta["max_key"] == 100 and len(snap.keys) == 10
    src.rows[(101,)] = {"ID": 101, "V": "a"}
    r2 = cycle(t, src, store, 15)
    assert (src.a_bounds[1], r2.new) == (90, 1)
    assert state.load(store, t).meta["max_key"] == 101


def test_full_every_minutes_alternates_and_keeps_all_keys(store):
    t = table("key_range", "ID", keys_back=10, full_every_minutes=60)
    src = FakeSource({(i,): {"ID": i, "V": "a"} for i in range(1, 101)}, T0)
    res = [cycle(t, src, store, m) for m in (0, 15, 30, 60)]
    assert [r.mode for r in res] == ["full", "window", "window", "full"]
    assert res[3].new == 0                                         # no pruning: the next full read finds no "new" keys
    assert len(state.load(store, t).keys) == 100
    src.rows[(5,)]["V"] = "old row changed"
    assert cycle(t, src, store, 120).changed == 1                  # caught by the next full read


def test_bootstrap_without_emit(store):
    t = table("full", bootstrap_emit=False)
    src = FakeSource(rows_created(3), T0)
    r = cycle(t, src, store)
    assert (r.new, r.rows_b, r.missing_b, changes(store, t, r.cycle_id)) == (3, 0, 0, None)
    assert len(state.load(store, t).keys) == 3
    src.rows[(1,)]["V"] = "b"
    assert cycle(t, src, store, 15).changed == 1


# --- Phase B cap, source columns ---------------------------------------------------------------------------

def test_phase_b_cap_spreads_a_big_change_over_cycles_without_losing_rows(store):
    t = table("full", phase_b_max=3)
    src = FakeSource(rows_created(7), T0)
    seen, deferred = [], []
    for i in range(4):
        r = cycle(t, src, store, 15 * i)
        deferred.append(r.deferred)
        ch = changes(store, t, r.cycle_id)
        seen += [] if ch is None else ch["ID"].tolist()
    assert deferred == [4, 1, 0, 0]                   # 7 new keys: 3 + 3 + 1
    assert sorted(seen) == list(range(1, 8))           # every row once, none twice
    snap = state.load(store, t)
    assert len(snap.keys) == 7


def test_phase_b_cap_after_an_update_to_every_row(store):
    t = table("full", phase_b_max=2)
    src = FakeSource(rows_created(5), T0)
    for i in range(3):                                 # bootstrap over 3 cycles: 2 + 2 + 1
        cycle(t, src, store, 15 * i)
    for r in src.rows.values():                        # e.g. a new source column: every hash changes
        r["V"] = r["V"] + "!"
    rs = [cycle(t, src, store, 45 + 15 * i) for i in range(4)]
    assert [r.changed for r in rs] == [5, 3, 1, 0] and [r.rows_b for r in rs] == [2, 2, 1, 0]


class ColumnSource(FakeSource):
    def __init__(self, rows, now, names):
        super().__init__(rows, now)
        self.names = names

    def columns(self, t):
        from edp_realtime.sqlbuild import Column
        return [Column(n, "VARCHAR2", 10) for n in self.names]


def test_change_file_carries_the_source_columns_and_a_column_change_is_noticed(store):
    t = table("full")
    src = ColumnSource(rows_created(2), T0, ["ID", "V", "CREATED"])
    r = cycle(t, src, store)
    data = store.read(f"{state.base(t)}/changes/cycle={r.cycle_id}/part-0.parquet")
    meta = json.loads(pq.read_table(io.BytesIO(data)).schema.metadata[state.COLUMNS_META])
    assert [c["name"] for c in meta] == ["ID", "V", "CREATED"] and meta[1]["data_length"] == 10
    assert not r.columns_changed and state.load(store, t).meta["columns"] == ["ID", "V", "CREATED"]
    src.names.append("NOTE")
    for row in src.rows.values():
        row["NOTE"] = None
    r2 = cycle(t, src, store, 15)
    assert r2.columns_changed and r2.changed == 2


# --- locking, crash safety, dry run ----------------------------------------------------------------------

def test_lock_held_skips_and_expired_lock_is_taken_over(store):
    t = table("full")
    src = FakeSource(rows_created(1), T0)
    lock = f"{state.base(t)}/LOCK.json"
    store.write(lock, json.dumps({"cycle_id": "x", "expires": (U0 + timedelta(minutes=10)).isoformat()}).encode())
    assert cycle(t, src, store).status == "SKIPPED_LOCKED"
    assert cycle(t, src, store, 20).status == "OK"                  # lock expired after 10 min
    assert store.read(lock) is None


def test_skipped_cycle_is_recorded_in_the_metrics_and_keeps_the_lock(store):
    t = table("full")
    src = FakeSource(rows_created(1), T0)
    lock = f"{state.base(t)}/LOCK.json"
    store.write(lock, json.dumps({"cycle_id": "x", "expires": (U0 + timedelta(minutes=10)).isoformat()}).encode())
    r = cycle(t, src, store)
    m = json.loads(store.read(f"{state.base(t)}/metrics/{r.cycle_id[:8]}/{r.cycle_id}.json"))
    assert m["status"] == "SKIPPED_LOCKED" and '"cycle_id": "x"' in m["error"]
    assert json.loads(store.read(lock))["cycle_id"] == "x"          # the holder's lock is left alone
    assert src.a_bounds == []                                       # no source access


def test_lock_of_a_task_killed_at_the_limit_is_taken_over_by_the_next_cycle(store):
    """The Airflow task limit is 12 min: the lock must be free again before the next cycle 15 min later."""
    from edp_realtime import cycle as cyc
    assert 12 < cyc.LOCK_MINUTES < 15
    t = table("full")
    src = FakeSource(rows_created(1), T0)
    lock = f"{state.base(t)}/LOCK.json"
    assert cyc._acquire(store, lock, "killed", U0, cyc.LOCK_MINUTES)    # taken, never released (task killed)
    assert cycle(t, src, store, 12).status == "SKIPPED_LOCKED"            # still inside the task limit
    assert cycle(t, src, store, 15).status == "OK"                        # next cycle takes over
    assert store.read(lock) is None


def test_crash_before_commit_repeats_the_cycle(store, monkeypatch):
    t = table("full")
    src = FakeSource(rows_created(1), T0)
    cycle(t, src, store)
    src.rows[(1,)]["V"] = "b"
    real_write = store.write

    def failing(path, data):
        if path.endswith("CURRENT.json"):
            raise OSError("store down")
        real_write(path, data)

    monkeypatch.setattr(store, "write", failing)
    r = cycle(t, src, store, 15)
    monkeypatch.setattr(store, "write", real_write)
    assert r.status == "ERROR" and changes(store, t, r.cycle_id) is not None
    again = cycle(t, src, store, 30)
    assert again.changed == 1                                       # snapshot was not committed: change repeated


def test_dry_run_writes_nothing(store):
    t = table("full")
    src = FakeSource(rows_created(2), T0)
    r = cycle(t, src, store, dry_run=True)
    assert (r.status, r.new) == ("DRY_RUN", 2)
    assert store.list("") == []


def test_error_in_one_table_is_reported(store):
    t = table("full")
    src = FakeSource(rows_created(1), T0)
    src.phase_a = lambda *_: (_ for _ in ()).throw(RuntimeError("ORA-03113"))
    r = cycle(t, src, store)
    assert r.status == "ERROR" and "ORA-03113" in r.error
    assert store.read(f"{state.base(t)}/LOCK.json") is None


# --- deferred rows stay inside the window until fetched --------------------------------------------------

def run_cycles(t, src, store, minutes):
    """Cycles at the given minutes; returns the emitted IDs (all cycles) and the results."""
    seen, res = [], []
    for m in minutes:
        r = cycle(t, src, store, m)
        res.append(r)
        ch = changes(store, t, r.cycle_id)
        seen += [] if ch is None else ch["ID"].tolist()
    return seen, res


def stamped(n, stamp, start=1):
    return {(i,): {"ID": i, "V": "a", "STAMP": stamp} for i in range(start, start + n)}


def test_stamp_bulk_change_larger_than_the_cap_is_not_lost(store):
    t = table("stamp", "STAMP", overlap_minutes=60, phase_b_max=3, bootstrap_emit=False)
    src = FakeSource(stamped(30, T0 - timedelta(hours=2)), T0)
    cycle(t, src, store)                                             # snapshot only
    for r in src.rows.values():
        r.update(V="b", STAMP=T0 + timedelta(minutes=10))
    seen, res = run_cycles(t, src, store, range(15, 15 * 13, 15))
    assert sorted(seen) == list(range(1, 31))                       # every row once
    assert [r.deferred for r in res[:10]] == [27, 24, 21, 18, 15, 12, 9, 6, 3, 0]
    assert all(r.status == "OK" for r in res)
    assert "pending_lo" not in state.load(store, t).meta


def test_stamp_deferral_after_a_long_gap_is_not_lost(store):
    t = table("stamp", "STAMP", overlap_minutes=60, phase_b_max=3)
    src = FakeSource({}, T0)
    cycle(t, src, store)
    src.rows.update(stamped(10, T0 + timedelta(minutes=5)))
    seen, res = run_cycles(t, src, store, [120, 135, 150, 165, 180])
    assert sorted(seen) == list(range(1, 11))
    assert res[0].deferred == 7 and res[-1].deferred == 0


def test_stamp_deferral_in_the_bootstrap_cycle_is_not_lost(store):
    t = table("stamp", "STAMP", overlap_minutes=60, phase_b_max=3)
    src = FakeSource(stamped(10, T0 - timedelta(hours=5)), T0)
    seen, res = run_cycles(t, src, store, range(0, 15 * 5, 15))
    assert res[0].mode == "bootstrap" and res[0].deferred == 7
    assert sorted(seen) == list(range(1, 11))
    assert src.a_bounds[1] == T0 - timedelta(hours=24)              # the next window reaches back to the bootstrap bound


def test_deferred_rows_survive_failed_and_skipped_cycles(store):
    t = table("stamp", "STAMP", overlap_minutes=60, phase_b_max=3)
    src = FakeSource({}, T0)
    cycle(t, src, store)
    src.rows.update(stamped(10, T0 + timedelta(minutes=5)))
    assert cycle(t, src, store, 120).deferred == 7
    src.phase_a = lambda *_: (_ for _ in ()).throw(RuntimeError("ORA-03113"))
    assert cycle(t, src, store, 135).status == "ERROR"
    del src.phase_a
    lock = f"{state.base(t)}/LOCK.json"
    store.write(lock, json.dumps({"cycle_id": "x", "expires": (U0 + timedelta(minutes=160)).isoformat()}).encode())
    assert cycle(t, src, store, 150).status == "SKIPPED_LOCKED"
    store.delete(lock)
    seen, res = run_cycles(t, src, store, [400, 415, 430])          # hours later
    assert len(set(seen)) == len(seen) == 7 and res[-1].deferred == 0


def test_key_range_deferral_is_not_lost_and_pruning_keeps_the_widened_window(store):
    t = table("key_range", "ID", keys_back=5, phase_b_max=3, bootstrap_emit=False)
    src = FakeSource({(i,): {"ID": i, "V": "a"} for i in range(1, 11)}, T0)
    cycle(t, src, store)                                             # lo 5
    src.rows.update({(i,): {"ID": i, "V": "a"} for i in range(11, 41)})
    seen, res = run_cycles(t, src, store, range(15, 15 * 12, 15))
    assert sorted(seen) == list(range(11, 41))                      # every key once: none pruned too early
    assert src.a_bounds[1:11] == [5] * 10 and res[9].deferred == 0
    assert src.a_bounds[11] == 35                                    # backlog drained: normal window again
    assert "pending_lo" not in state.load(store, t).meta


def test_created_deferral_near_the_window_edge_is_not_lost(store):
    t = table("created", "CREATED", days=1, phase_b_max=3)
    src = FakeSource({}, T0)
    cycle(t, src, store)
    src.rows.update(rows_created(10, created=T0 + timedelta(minutes=15) - timedelta(hours=23, minutes=30)))
    seen, res = run_cycles(t, src, store, range(15, 15 * 6, 15))
    assert sorted(seen) == list(range(1, 11)) and res[3].deferred == 0


def test_full_read_that_defers_is_repeated_until_the_backlog_is_drained(store):
    t = table("stamp", "STAMP", overlap_minutes=60, full_every_minutes=60, phase_b_max=3)
    src = FakeSource(stamped(30, T0 - timedelta(days=3)), T0)        # only a full read sees these rows
    seen, res = run_cycles(t, src, store, range(0, 15 * 11, 15))
    assert [r.mode for r in res] == ["full"] * 10 + ["window"]
    assert sorted(seen) == list(range(1, 31))
    assert state.load(store, t).meta["last_full_read"] == (T0 + timedelta(minutes=135)).isoformat()


def test_pending_bound_is_cleared_and_meta_is_unchanged_without_deferral(store):
    t = table("stamp", "STAMP", overlap_minutes=60, phase_b_max=3)
    src = FakeSource({}, T0)
    cycle(t, src, store)
    plain = set(state.load(store, t).meta)
    src.rows.update(stamped(5, T0 + timedelta(minutes=5)))
    cycle(t, src, store, 120)
    assert state.load(store, t).meta["pending_lo"] == (T0 - timedelta(minutes=60)).isoformat()
    before = store.list("")
    assert cycle(t, src, store, 135, dry_run=True).lo == str(T0 - timedelta(minutes=60))   # widened bound
    assert store.list("") == before
    cycle(t, src, store, 135)                                        # fetches the last 2
    assert set(state.load(store, t).meta) == plain
    cycle(t, src, store, 150)
    assert src.a_bounds[-1] == T0 + timedelta(minutes=135 - 60)      # normal bound again


def test_snapshot_without_pending_field_still_works(store):
    """A snapshot from the version before pending_lo: deferred keys kept their old entry, no pending bound."""
    t = table("stamp", "STAMP", overlap_minutes=60, phase_b_max=3)
    keys = pd.DataFrame({"KEY": ["1"], "HASH": ["OLD"]})
    meta = {"table": t.fqn, "read_time": T0.isoformat(), "window": {"kind": "stamp"}}
    state.save(store, t, state.Snapshot(keys=keys, meta=meta), "20261113T065900Z")
    src = FakeSource(stamped(2, T0 + timedelta(minutes=5)), T0)
    r = cycle(t, src, store, 15)
    assert (r.status, r.new, r.changed, src.a_bounds) == ("OK", 1, 1, [T0 - timedelta(minutes=60)])
    assert "pending_lo" not in state.load(store, t).meta
