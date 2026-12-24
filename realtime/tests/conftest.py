from __future__ import annotations

import hashlib
import json
from datetime import datetime

import pandas as pd
import pytest

from edp_realtime.config import TableConfig, Window
from edp_realtime.source import join_key
from edp_realtime.store import LocalStore


class FakeSource:
    """In-memory table with the window semantics of the Oracle source. rows: key tuple -> column dict."""

    def __init__(self, rows: dict[tuple, dict], now: datetime):
        self.rows, self._now = rows, now
        self.read_only_txn = True
        self.a_bounds: list = []
        self.b_keys: list[list[str]] = []
        self.before_b = None            # callable(rows) run between Phase A and Phase B

    @staticmethod
    def hash(row: dict) -> str:
        return hashlib.md5(json.dumps(row, sort_keys=True, default=str).encode()).hexdigest().upper()

    def now(self) -> datetime:
        return self._now

    def max_key(self, t: TableConfig):
        return max(k[0] for k in self.rows) if self.rows else None

    def phase_a(self, t: TableConfig, lo) -> pd.DataFrame:
        self.a_bounds.append(lo)
        w, out = t.window, []
        for k, r in self.rows.items():
            if lo is not None and w.kind != "full":
                v = k[0] if w.kind == "key_range" else r.get(w.column)
                if v is None or (v <= lo if w.kind == "key_range" else v < lo):
                    continue
            out.append((join_key(k), self.hash(r)))
        return pd.DataFrame(out, columns=["KEY", "HASH"])

    def phase_b(self, t: TableConfig, keys: list[str]) -> pd.DataFrame:
        self.b_keys.append(list(keys))
        if self.before_b:
            self.before_b(self.rows)
        want = set(keys)
        recs = [{**r, "KEY": join_key(k), "HASH": self.hash(r)} for k, r in self.rows.items() if join_key(k) in want]
        return pd.DataFrame(recs)


def table(kind: str, column: str | None = None, **kw) -> TableConfig:
    wkw = {k: kw.pop(k) for k in ("overlap_minutes", "days", "keys_back", "full_every_minutes") if k in kw}
    return TableConfig(owner="SRCC", name="T", key=("ID",), window=Window(kind=kind, column=column, **wkw), **kw)


@pytest.fixture
def store(tmp_path):
    return LocalStore(tmp_path / "store")
