#!/usr/bin/env python3
"""READ-ONLY: compare two RAW slices row by row (e.g. the VM pilot output against the slice Spark wrote).

Both slices are read with all columns (INT96 timestamps as microseconds, so pre-1677 dates do not overflow), sorted by
EDP_ROW_HASH and compared column by column on the values as stored. Also compared: column names/types/nullability,
parquet physical types, the org.apache.spark.* footer keys. File count and file names are expected to differ.

    python -I compare_slices.py --store oci \
        --a prod:raw/app/core/amnd/load_dt=2026-06-22-20-01-52/ \
        --b edp-dbt-airflow-prd:vm_backfill_pilot/amnd/load_dt=2026-06-22-20-01-52/
Exit 0 = PASS (data identical), 1 = data differs.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import pyarrow as pa
import pyarrow.compute as pc

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from objstore import make_store, open_parquet  # noqa: E402

HASH = "EDP_ROW_HASH"


def read_slice(store, spec):
    bucket, prefix = spec.split(":", 1)
    objs = store.list(bucket, prefix)
    parts = [(n, s) for n, s in objs if n.endswith(".parquet")
             and not any(seg.startswith(("_", ".")) for seg in n[len(prefix):].split("/"))]
    if not parts:
        raise SystemExit(f"no part files under {spec}")
    tabs, phys, kv = [], {}, {}
    for n, s in parts:
        pf = open_parquet(store, bucket, n, s, coerce_int96_timestamp_unit="us")
        if pf.metadata.num_rows:
            tabs.append(pf.read().replace_schema_metadata(None))
        for i in range(len(pf.schema)):
            phys.setdefault(pf.schema.column(i).name, set()).add(pf.schema.column(i).physical_type)
        for k, v in (pf.metadata.metadata or {}).items():
            if k.startswith(b"org.apache.spark"):
                kv.setdefault(k.decode(), set()).add(v.decode(errors="replace")[:200])
    t = pa.concat_tables(tabs, promote_options="none") if tabs else None
    return {"spec": spec, "files": len(parts), "success": any(n.endswith("/_SUCCESS") for n, _ in objs),
            "table": t, "phys": {k: sorted(v) for k, v in phys.items()}, "kv": {k: sorted(v) for k, v in kv.items()}}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--store", default="oci")
    ap.add_argument("--a", required=True, help="bucket:prefix of the reference slice (Spark)")
    ap.add_argument("--b", required=True, help="bucket:prefix of the slice to check (VM)")
    ap.add_argument("--out", help="write the full report as JSON here")
    x = ap.parse_args(argv)
    store = make_store(x.store)
    A, B = read_slice(store, x.a), read_slice(store, x.b)
    ta, tb = A["table"], B["table"]
    r = {"a": {k: A[k] for k in ("spec", "files", "success")}, "b": {k: B[k] for k in ("spec", "files", "success")},
         "rows_a": ta.num_rows if ta else 0, "rows_b": tb.num_rows if tb else 0}
    ok = True
    sa = [(f.name, str(f.type), f.nullable) for f in ta.schema]
    sb = [(f.name, str(f.type), f.nullable) for f in tb.schema]
    r["schema_equal"] = sa == sb
    if not r["schema_equal"]:
        r["schema_diff"] = {"only_a": [c for c in sa if c not in sb], "only_b": [c for c in sb if c not in sa]}
        ok = False
    r["physical_type_diff"] = {c: [A["phys"].get(c), B["phys"].get(c)] for c in set(A["phys"]) | set(B["phys"])
                               if A["phys"].get(c) != B["phys"].get(c)}
    r["spark_footer_diff"] = {k: [A["kv"].get(k), B["kv"].get(k)] for k in set(A["kv"]) | set(B["kv"])
                              if A["kv"].get(k) != B["kv"].get(k)}
    if r["physical_type_diff"]:
        ok = False
    ha, hb = set(ta[HASH].to_pylist()), set(tb[HASH].to_pylist())
    r.update({"distinct_hash_a": len(ha), "distinct_hash_b": len(hb), "hash_only_a": len(ha - hb),
              "hash_only_b": len(hb - ha)})
    if ha != hb or r["rows_a"] != r["rows_b"] or len(ha) != r["rows_a"]:
        ok = False
    same_cols = [c[:2] for c in sa] == [c[:2] for c in sb]          # names + types (nullability reported above)
    if same_cols and ha == hb and len(ha) == r["rows_a"] == r["rows_b"]:
        ta = ta.sort_by(HASH); tb = tb.sort_by(HASH)
        diffs = {}
        for name in ta.schema.names:
            ca, cb = ta[name], tb[name]
            if ca.equals(cb):
                continue
            neq = pc.or_(pc.fill_null(pc.not_equal(ca, cb), False), pc.xor(pc.is_null(ca), pc.is_null(cb)))
            diffs[name] = int(pc.sum(neq).as_py() or 0)
        r["column_value_diffs"] = diffs
        if diffs:
            ok = False
        ts_cols = [f.name for f in ta.schema if pa.types.is_timestamp(f.type)]
        r["timestamps_before_1583_rows"] = {c: int(pc.sum(pc.less(pc.year(ta[c]), 1583)).as_py() or 0)
                                            for c in ts_cols}
    r["result"] = "PASS" if ok else "DIFF"
    if x.out:
        with open(x.out, "w") as f:
            json.dump(r, f, indent=1, default=str)
    print("VMBF_COMPARE " + json.dumps(r, default=str)[:900])
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
