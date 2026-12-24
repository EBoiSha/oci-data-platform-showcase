# vm_backfill: re-make or reload a RAW slice without Spark

The Spark postprocess writes the rows of a `_DELTA` slice whose row hash is in no RAW part file yet. These tools do the
same with pyarrow on a small VM: no Data Flow run, no Spark committer, no 180-minute limit. In a pilot the VM output of
one slice was identical to Spark's: same rows, same hash set, same values, physical types and footer.

| File | What |
|---|---|
| `vm_raw_remake.py` | `plan` (read-only), `pilot` (writes to a scratch prefix), `live` (writes the slice, only with `--confirm`) |
| `vm_reload.py` | Reload any tables with a WHERE condition. Everything else is looked up in the job registry. Scratch by default |
| `vm_extract.py` | Source to parquet without Spark (Oracle, SQL Server), laid out like the newest slice, same row hash |
| `compare_slices.py` | Two slices row by row: values, physical types, footer keys |
| `hash_check_2x.py` | Recomputes the Spark row hash from the stored columns and counts matches |
| `adw.py` | Warehouse side of `live`: context check, RUNNING guard, audit row, external-table sync |
| `objstore.py` | Object Storage through the OCI SDK, or a local folder (tests) |
| `dbident.py` | One technical identity for every database session of these tools |

## How a re-make works

1. **Preflight:** the `_DELTA` slice has part files, `_SUCCESS` and no `_temporary`; the RAW slice is empty.
2. **Pass 1:** the delta's hashes become sorted uint64 pairs (~40 bytes per row). Every RAW part file is read, hash
   column only, with ranged GETs. Memory grows with the delta, not with RAW.
3. **Pass 2:** the delta's row groups are filtered and written unchanged. INT96 timestamps stay INT96, so year 1492 or
   year 1 does not overflow. Compression and Spark's footer keys are copied.
4. **Date rebase** (`--rebase auto`): Spark 3 writes the proleptic Gregorian calendar, the warehouse reads the hybrid
   Julian one. When the newest RAW slice carries Spark's `legacy*` footer keys and the delta does not, values before
   1582-10-15 are rebased as Spark's LEGACY mode does.
5. **Commit:** one part file, uploaded create-only (`if-none-match: *`), then `_SUCCESS`. A partial slice cannot exist.
6. **Audit and sync** (`live`): audit row RUNNING → SUCCESS or ERROR, external table synced with its columns kept,
   slice counted through the external table. Watermarks, context rows and other slices are never changed.

## Usage

```bash
python vm_raw_remake.py plan  --store oci --raw-bucket <lake> --raw-folder <raw> --delta-folder <delta> --slice <load_dt>
python vm_raw_remake.py live  ... --job-name <PROJECT.SCHEMA.TABLE> --raw-table-id <id> --db oracle --confirm

python vm_reload.py RAW_APP_CORE.PROJECT_OWNER --resolve-only                                   # what the name resolves to
python vm_reload.py RAW_APP_CORE.PROJECT_OWNER --where "LAST_UPDATE_DATE >= DATE '2026-11-01'"  # scratch: counts new rows
python vm_reload.py RAW_APP_CORE.PROJECT_OWNER --where "..." --live --confirm                   # new _DELTA + RAW slice
```

Connections and paths come from `vmbf_config.json` ([example](vmbf_config.example.json)), which holds no secrets.

**SQL Server sources** have no `_DELTA` slice: like Spark, the reload writes the RAW slice itself. The WHERE condition
is then T-SQL, the connection uses `ApplicationIntent=ReadOnly`, and only the generated SELECT is sent.

**Known limit:** a create-only upload that is retried after a lost response can fail with 412 although the file landed.
Re-list the slice before anything else.

## Tests

```bash
python -m pytest -q      # offline, on a synthetic lake
```
