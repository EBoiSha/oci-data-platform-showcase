"""hash_check_2x.py <table>:<load_dt> ...  (bucket prod, raw/app/core/<table>_delta/)

Read-only on the VM: recompute EDP_ROW_HASH of a 2.x _DELTA slice from its own columns, as Spark 2.x does
(md5(concat(coalesce(col,'')...)) over all columns except ORA_ROWSCN, EDP_ROW_HASH, EDP_ETL_*), and count matches.
Prints counts and column types only, never values.
Spark string forms: timestamps 'yyyy-MM-dd HH:mm:ss[.fraction without trailing zeros]' in UTC with 4-digit years
(year 1 -> '0001-...'), NULL -> ''."""
import hashlib, sys
from datetime import timedelta, timezone
from decimal import Decimal
import pyarrow as pa
sys.path.insert(0, __import__("os").path.dirname(__import__("os").path.abspath(__file__)))
from objstore import make_store, open_parquet

SKIP = {"ORA_ROWSCN", "EDP_ROW_HASH", "EDP_ETL_JOB_NAME", "EDP_ETL_JOB_TIME"}

def sstr(v, shift):
    if v is None:
        return ""
    if hasattr(v, "strftime") and hasattr(v, "hour"):
        v = v + shift
        s = f"{v.year:04d}-{v.month:02d}-{v.day:02d} {v.hour:02d}:{v.minute:02d}:{v.second:02d}"
        return s + ("." + f"{v.microsecond:06d}".rstrip("0") if v.microsecond else "")
    if hasattr(v, "strftime"):
        return f"{v.year:04d}-{v.month:02d}-{v.day:02d}"
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, float):
        return repr(v) if "e" not in repr(v) else repr(v).replace("e", "E")
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)

st = make_store("oci")
for table, sl in [a.split(":") for a in sys.argv[1:]]:
    pre = f"raw/app/core/{table}_delta/load_dt={sl}/"
    files = [o for o in st.list("prod", pre) if o[0].endswith(".parquet")]
    pf = open_parquet(st, "prod", files[0][0], files[0][1], coerce_int96_timestamp_unit="us")
    cols = [f.name for f in pf.schema_arrow if f.name not in SKIP]
    types = sorted({str(f.type) for f in pf.schema_arrow if f.name in cols})
    t = pf.read(columns=cols + ["EDP_ROW_HASH"]).to_pylist()
    stored = [r["EDP_ROW_HASH"] for r in t]
    res = {}
    for name, shift in (("UTC", timedelta(0)), ("+01", timedelta(hours=1))):
        res[name] = sum(hashlib.md5("".join(sstr(r[c], shift) for c in cols).encode("utf-8")).hexdigest() == h.lower()
                        for r, h in zip(t, stored))
    lower = sum(h == h.lower() for h in stored)
    print(f"{table} {sl[:10]} rows={len(t)} cols={len(cols)} types={types} stored_lowercase={lower} match_UTC={res['UTC']} match_+01={res['+01']}")
