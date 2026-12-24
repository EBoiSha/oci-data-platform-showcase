"""Snapshot of a table: key -> last row hash, plus the cycle metadata.

Layout per table under the store root:
  <OWNER>/<TABLE>/state/<cycle_id>.parquet   KEY, HASH
  <OWNER>/<TABLE>/state/CURRENT.json         points at the snapshot of the last committed cycle
Writing CURRENT.json is the commit point of a cycle; everything before it can be repeated.
"""
from __future__ import annotations

import io
import json
from dataclasses import dataclass, field

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .config import TableConfig
from .store import Store


def base(t: TableConfig) -> str:
    return f"{t.owner}/{t.name}"


@dataclass
class Snapshot:
    keys: pd.DataFrame = field(default_factory=lambda: pd.DataFrame({"KEY": pd.Series(dtype=str),
                                                                       "HASH": pd.Series(dtype=str)}))
    meta: dict = field(default_factory=dict)

    @property
    def empty(self) -> bool:
        return not self.meta


COLUMNS_META = b"edp_rt_columns"      # Parquet file metadata of a change file: the source columns (JSON)


def to_parquet(df: pd.DataFrame, columns: list[dict] | None = None) -> bytes:
    """columns: source column definitions (name, data_type, data_length, precision, scale) stored with the file."""
    tbl = pa.Table.from_pandas(df, preserve_index=False)
    if columns is not None:
        tbl = tbl.replace_schema_metadata({**(tbl.schema.metadata or {}), COLUMNS_META: json.dumps(columns).encode()})
    buf = io.BytesIO()
    pq.write_table(tbl, buf, compression="zstd")
    return buf.getvalue()


def load_meta(store: Store, t: TableConfig) -> dict | None:
    """CURRENT.json only (the snapshot itself can be large)."""
    cur = store.read(f"{base(t)}/state/CURRENT.json")
    return None if cur is None else json.loads(cur)


def load(store: Store, t: TableConfig) -> Snapshot:
    cur = store.read(f"{base(t)}/state/CURRENT.json")
    if cur is None:
        return Snapshot()
    meta = json.loads(cur)
    data = store.read(meta["state_object"])
    if data is None:
        raise RuntimeError(f"{t.fqn}: CURRENT.json points at a missing snapshot {meta['state_object']}")
    return Snapshot(keys=pq.read_table(io.BytesIO(data)).to_pandas(), meta=meta)


def save(store: Store, t: TableConfig, snap: Snapshot, cycle_id: str, keep: int = 5) -> None:
    obj = f"{base(t)}/state/{cycle_id}.parquet"
    store.write(obj, to_parquet(snap.keys))
    meta = dict(snap.meta, cycle_id=cycle_id, state_object=obj, rows=len(snap.keys))
    store.write(f"{base(t)}/state/CURRENT.json", json.dumps(meta, default=str, indent=1).encode())
    snap.meta = meta
    olds = [p for p in store.list(f"{base(t)}/state") if p.endswith(".parquet") and p != obj]
    for p in olds[:-keep] if keep else olds:      # keep the last few snapshots for inspection
        store.delete(p)
