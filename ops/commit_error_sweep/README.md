# Daily commit-error sweep (read-only)

Finds the RAW slices a night lost to Spark commit errors and says what each one needs. It reads only: SELECTs in the
warehouse, ListObjects and HEAD in Object Storage. It writes local files and **draft** cleanup files, which are
reviewed and run separately.

```bash
export OCI_REST_API_DIR=/path/to/oci_rest_client     # folder with the OCI REST client and its config
python commit_error_sweep.py                    # last 24 h
python commit_error_sweep.py --hours 360        # backlog view: every failed night of 15 days and its state today
python commit_error_sweep.py --events-csv output/<run>/events.csv --out output/<run>   # re-classify, no DB call
```

## What it does

1. `sweep_events_readonly.sql`: the audit rows with a commit error in the window, with the table's storage, its
   `_DELTA` storage and the last later success. Aborts when the result is not from the expected database.
2. Determines the failed night from the task run id, or from the last `_DELTA` slice before the postprocess started.
3. Lists the table folder and the night's `_DELTA` slice, then classifies:

| Finding | Meaning | Action |
|---|---|---|
| DROP_RISK | a `.parquet` deeper than `load_dt=<v>/<file>` | quarantine + delete before the next run, else the external table is dropped |
| TEMP | `_temporary` entries in the slice | delete, then backfill |
| PARTIAL | part files, no `_SUCCESS` | save the listing, delete the parts, backfill the same day |
| EMPTY | only the plain partition marker | backfill, if the `_DELTA` slice has data |
| COMPLETE | `_SUCCESS` + parts | none |

## Output

- `REPORT.md`: actions before the next night, one row per failed night, objects to remove.
- `queue_candidates.csv`: input for the backfill queue.
- `listing_<TABLE_ID>_<ldt>.json`: full listing of every slice that needs a cleanup, saved before any delete.
- `cleanup/`: draft scripts. Each file is size-checked, copied to quarantine, checked again and only then deleted; the
  script stops at the first mismatch.
