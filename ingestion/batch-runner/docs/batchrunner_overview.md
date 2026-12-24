# BatchRunner (batch-runner) overview


"BatchRunner" is `src/batch_runner.py` in this folder. Paths below are those of the original repository (`runner/…`, `tools/…`); this copy holds the runner, the build script, two operator scripts and the tests. The ingestion framework and its job sources are not included.

## 1. Purpose

- **Batch ingestion:** run the ingestion of many tables (delta + postprocess) inside **one** OCI Data Flow Spark application, instead of one Data Flow run per table started by an OCI Data Integration (DI) pipeline. It reuses the **unchanged job code** (`IngestionJob` 1.0.0 / 2.0.0 / 2.0.1 / 2.1.0, `IngestionJobPostProcess` 1.0.0) on the PROD framework `edpspark-framework-1.1`, embedded verbatim and sha256-checked.
- **Backfill:** re-make RAW slices that a night never wrote (the delta succeeded, the postprocess failed, mostly Spark 3.5.0 "Authorized committer" commit aborts), clean the leftovers of aborted commits, and bring BASE up to date afterwards.
- **Finding what was lost:** a daily read-only sweep classifies commit errors ([`ops/commit_error_sweep`](../../../ops/commit_error_sweep)).

## 2. Repository structure

| Path | What it is |
|---|---|
| `runner/src/batch_runner.py` | The runner (v0.3.3). Version history in the file header. |
| `runner/src/archive/` | Sources of deployed versions 0.1.0 to 0.3.2 (never rebuilt). |
| `runner/build_batch_script.py` | Builds `dist/batch_ingestion-{v}.py` = runner + PROD job sources (raw strings, sha256-checked) + entry point. Refuses to rebuild a version listed in `DEPLOYED`. |
| `runner/dist/` | Built scripts as deployed to `oci://dataflow-scripts@examplens/prod/jobs/batch_ingestion-{v}/`. |
| `runner/prod_snapshot/` | Job sources and framework, used by the build and tests. Not part of this copy. |
| `runner/scripts/batch_test.py` | Deploy/run CLI over OCI REST: `status`, `upload`, `create-app`, `start`, `watch`, `logs`. Change commands are dry runs without `--confirm`. |
| `runner/scripts/run_conf.py` | Spark settings sent with every run (dynamic allocation, FAIR scheduler, parquet rebase, executor TCP keepalive). |
| `runner/scripts/backfill_queue.py` | 0.3.1 lane driver: one Data Flow run per missed slice from a queue CSV. |
| `runner/scripts/missed_slices.py` | 0.3.3 driver: packs open slices into runs, `plan` / `precheck` read-only, `run --confirm`. |
| `runner/tests/`, `runner/tests_spark35/` | pytest suite on fake Spark/metadata; optional real Spark 3.5 tests. |
| `runner/sql/validate_batch_test.sql` | Read-only ADW checks before/after a test run (RUNNING rows, watermark, results). |
| `tools/commit_error_sweep/` | Daily read-only sweep of Spark commit errors; classifies slices (DROP_RISK, TEMP, PARTIAL, ...) and writes draft cleanups. |

## 3. Architecture

```mermaid
flowchart LR
  subgraph SRC["Source systems"]
    ORA[("Oracle DBs")]
    MSS[("SQL Server")]
    SPL["SharePoint lists (2.1.0 only)"]
  end
  subgraph CTRL["Who starts runs"]
    LAU["EDPSPARK launcher (DI task), nightly groups"]
    AIR["Airflow commit-error sensor (0.3.2)"]
    OPS["Operator: batch_test.py / missed_slices.py"]
  end
  subgraph DF["OCI Data Flow (pool the batch pool)"]
    APP["App prod-edpspark-batch_ingestion-{v}"]
    BR["BatchRunner + embedded PROD jobs"]
    FW["Framework zip edpspark-framework-1.1"]
  end
  subgraph OS["OCI Object Storage"]
    SCR["dataflow-scripts: scripts, framework zip"]
    LAKE["Data lake: TABLE_DELTA/load_dt=... and TABLE/load_dt=..."]
    QUA["quarantine/autobf/{day}/"]
  end
  subgraph ADW["Autonomous Data Warehouse (ETLUSER)"]
    META["EDP_JOB_REGISTRY, EDP_BATCH_GROUP_CFG, properties"]
    AUD["EDP_JOB_AUDIT (status, counts, watermark)"]
    EXT["External partitioned tables over RAW"]
    BASE["BASE tables via DWH MERGE scripts"]
  end
  VAULT["OCI Vault: JDBC / ADW passwords"]

  LAU --> APP
  AIR --> APP
  OPS --> APP
  SCR --> APP
  APP --> BR
  FW --> BR
  BR -- "JDBC read since watermark" --> ORA
  BR --> MSS
  BR --> SPL
  BR -- "parquet slices" --> LAKE
  BR -- "cleanup copies" --> QUA
  BR -- "context, version, plan" --> META
  BR -- "audit rows" --> AUD
  BR -- "DBMS_CLOUD external table" --> EXT
  BR --> VAULT
  EXT --> BASE
```

## 4. Main components

| Component | Where | Role |
|---|---|---|
| `run_batch()` | `batch_runner.py` | Entry point: parses args, `BatchRunner.start()`, `run()`, `stop()`, prints one `BATCH_SUMMARY {json}` line to stdout, raises if any table failed. |
| `BatchRunner` | `batch_runner.py` | Owns the single SparkSession and the shared Oracle session pool; resolves the ingestion version; plans tables; preflight and cleanup; runs tables serially or on a thread pool (FAIR scheduler pools); watchdog cancels overdue delta steps; deadline stops new tables. |
| `BatchJobMixin` | `batch_runner.py` | Mixed into each PROD job class so it can run as one table of a batch: job args from the batch (not `sys.argv`), private SparkConf view per table, audit key `{run}:{TABLE_ID}`, shared pool, no `spark.stop()` per table, wallet download serialised by a lock. |
| `BatchCatalog` | `batch_runner.py` | Read-only metadata SQL: project tables (the launcher's query), 30-night step times, group ingestion version, table storage. |
| `EmbeddedSource` / `load_embedded` | `batch_runner.py` | Each PROD job source is a raw string, sha256-checked, then `exec`'d into its own module only when its version is selected. |
| `build_parts` / `estimate_minutes` | `batch_runner.py` | `--part k/N`: longest-processing-time split by mean nightly minutes (outliers above 3x median dropped); deterministic, fingerprinted. |
| `slice_problems` / `cleanup_plan` | `batch_runner.py` | Backfill preflight and slice-state classification (MISSING, EMPTY, TEMP, PARTIAL, COMPLETE). |
| `EdpSpark` framework | `prod_snapshot/fw-1.1/.../edpspark.py` | Job lifecycle: `setup` (context rows, properties into SparkConf, audit start) -> `prepare_data` -> `process_data` -> `write_data` (parquet slice) -> `handle_postwrite` (ADW external table) -> `tear_down` (audit end). |
| `IngestionJob` {1.0.0, 2.0.0, 2.0.1, 2.1.0} | `prod_snapshot/v1/objects/` | Delta step: JDBC read from source since the watermark (ORA_ROWSCN or incremental columns), builds `EDP_ROW_HASH` (in Oracle for 1.0.0, in Spark for 2.x), writes the `_DELTA` slice. |
| `IngestionJobPostProcess` 1.0.0 | same | Reads the `_DELTA` slice and the whole RAW folder, left anti-join on `EDP_ROW_HASH`, writes the new RAW slice. |

### Run modes

| Mode | Flags | Since | What runs per table |
|---|---|---|---|
| Group run | `--project P [--part k/N] [--exclude-table-ids]` | 0.2.0 | delta, then postprocess only if delta succeeded |
| Manual list | `--jobs A,B --ingestion-version V` | 0.1.0 | same |
| Full load | (table without active `_DELTA` row) | 0.1.0 | one ingestion step under the base job name |
| Re-make missed slice | `--postprocess-only --jobs ... --process-date {load_dt}` | 0.3.1 | postprocess only; watermark untouched; preflight first |
| Clean aborted commit | `--clean-failed-slice` (with postprocess-only) / `--clean-only` | 0.3.2 | quarantine `_temporary` parquet, delete leftovers, then re-make |
| Several nights per run | `--postprocess-only --job-dates JOB=LOAD_DT,...` | 0.3.3 | postprocess per table with its own process date; one slice per table per run |

### Versions

| Version | Added | Used by |
|---|---|---|
| 0.1.0 | several tables in one Spark app (`--jobs`) | tests |
| 0.2.0 | `--project`, `--part`, timeouts, deadline | group migration |
| 0.3.0 | every ingestion version in one script (one per run) | nightly batch loader |
| 0.3.1 | `--postprocess-only` | backfill lanes |
| 0.3.2 | `--clean-failed-slice`, `--clean-only` | Airflow commit-error sensor |
| 0.3.3 | `--job-dates` | Missed-slice backfill driver |

## 5. Data flow

```mermaid
flowchart LR
  S[("Source table")] -- "JDBC, rows newer than watermark" --> D["TABLE_DELTA/load_dt=D (parquet)"]
  D -- "audit SUCCESS stores WATERMARK_VALUE" --> W[("EDP_JOB_AUDIT watermark")]
  D --> J{"left anti-join on EDP_ROW_HASH"}
  R0["TABLE/ (all earlier RAW slices)"] --> J
  J -- "rows not yet in RAW" --> R["TABLE/load_dt=D (parquet)"]
  R --> X["ADW external partitioned table (DBMS_CLOUD)"]
  X -- "DWH SCRIPT_SQL MERGE, nightly" --> B[("BASE table")]
  J -.->|commit abort, slice missing| G["commit_error_sweep"]
  G -.->|postprocess-only backfill| R
  R -.->|one-off catch-up MERGE| B
```

Key points:
- Every write is one partition folder `{HOST}{LOCATION}{PARTITION_NAME}={process date}` taken from the `EDP_JOB_REGISTRY` row.
- The watermark lives in the audit table (`WATERMARK_VALUE`, e.g. JSON `{"ORA_ROWSCN": ...}`). It belongs to the delta step, so a postprocess-only backfill never moves it.
- If the delta fails, the postprocess is skipped (watermark not advanced, next night re-reads). If the delta succeeds, the postprocess always runs; the timeout watchdog never cancels a postprocess.
- A missing RAW slice is not picked up by BASE scripts that read only the newest slice, hence a one-off catch-up MERGE after a backfill.

## 6. Key sequences

### Nightly group run

```mermaid
sequenceDiagram
  participant L as Launcher (DI)
  participant DF as Data Flow
  participant BR as BatchRunner
  participant M as ADW metadata
  participant S as Source DB
  participant O as Object Storage
  L->>DF: start run --project P --part k/N --process-date T
  DF->>BR: run_batch()
  BR->>M: EDP_BATCH_GROUP_CFG.INGESTION_VERSION
  BR->>BR: load + sha256-check that IngestionJob version
  BR->>M: active tables + 30 nights of step times
  BR->>BR: LPT split, keep part k
  loop each table (threads, FAIR pools)
    BR->>M: audit RUNNING (run:TABLE_ID of _DELTA)
    BR->>S: JDBC read since watermark
    BR->>O: write TABLE_DELTA/load_dt=T
    BR->>M: external table + audit SUCCESS (new watermark)
    BR->>O: read _DELTA slice + whole RAW folder
    BR->>O: write TABLE/load_dt=T (anti-join result)
    BR->>M: external table partition + audit SUCCESS
  end
  BR->>DF: stdout BATCH_SUMMARY {json}
```

### Backfill of missed slices (0.3.3)

```mermaid
sequenceDiagram
  participant Op as Operator
  participant W as missed_slices.py
  participant O as Object Storage
  participant DF as Data Flow
  participant BR as BatchRunner 0.3.3
  participant M as ADW
  Op->>W: plan, precheck (read-only)
  W->>O: list _DELTA and RAW slices
  Op->>W: run --confirm (daytime only)
  W->>O: re-check slices of the next run
  W->>DF: start run --postprocess-only --job-dates ... (+ keepalive, LEGACY rebase conf)
  DF->>BR: run_batch()
  BR->>O: preflight: _DELTA has data, RAW empty, no _temporary
  loop each table, own load_dt
    BR->>O: anti-join and write RAW slice
    BR->>M: audit row, watermark untouched
  end
  BR->>DF: stdout BATCH_SUMMARY
  W->>DF: read spark_application_stdout only
  W->>W: append output/missed_slices_state.jsonl
  Op->>M: catch-up MERGEs (named go)
```

## 7. Configuration

**Runner arguments** (`parse_batch_arguments`)

| Argument | Meaning |
|---|---|
| `--jobs` / `--project` / `--job-dates` | table source (one required) |
| `--process-date` | `YYYY-MM-DD-HH24-MI-SS`, Etc/GMT-1; required except with `--job-dates` |
| `--part k/N` | split of a project run, N at most 8 |
| `--exclude-table-ids` | tables that stay on their per-table DI pipeline |
| `--threads` | tables in parallel (max 8); more than 2 resizes the Oracle pool |
| `--table-timeout-minutes` | cancel a delta / full-load step's Spark job group |
| `--max-run-minutes` | no table starts after this; app hard limit is 180 min |
| `--ingestion-version` | 1.0.0, 2.0.0, 2.0.1, 2.1.0; must match `EDP_BATCH_GROUP_CFG`, never defaulted |
| `--postprocess-only`, `--clean-failed-slice`, `--clean-only` | backfill and cleanup modes |
| `--edp-properties-file` | framework properties JSON shipped with the app (default `edp-default-properties.json`) |

**Metadata in ADW (ETLUSER)**
- `EDP_JOB_REGISTRY`: per job HOST, LOCATION, PARTITION_NAME, FORMAT, WRITE_MODE, partitioning, active flag.
- `EDP_BATCH_GROUP_CFG`: ingestion version per project (group).
- Common and job-level properties: loaded into SparkConf as `edpspark.*` keys (incremental column, JDBC bounds, secret OCIDs, ...). The runner checks after every table that the shared `edpspark.*` conf did not change.
- `EDP_JOB_AUDIT`: one row per step, status, counts, error, watermark.

**Spark run settings** (`runner/scripts/run_conf.py`, sent by `batch_test.py start`)
- `RUN_CONF`: dynamic allocation 1 to 5 executors, quota policy, timeouts.
- `THREADED_CONF`: `spark.scheduler.mode=FAIR` when threads > 1.
- `NIGHTLY_PARITY_CONF`: Kryo; parquet rebase `*InWrite=LEGACY`, `*InRead=CORRECTED` (ADW reads pre-1582 dates in the Julian calendar).
- `EXECUTOR_KEEPALIVE_CONF`: Oracle TCP keepalive on executors (Data Flow sets it on the driver only).

**Data Flow application** (`batch_test.py create-app`): copy of the PROD `ingestion_job-2.0.1` app settings, new script `oci://dataflow-scripts@examplens/prod/jobs/batch_ingestion-{v}/`, archive `prod/jars/edpspark-framework-1.1.zip` (0.3.x), pool `the batch pool` by default, max duration 180 min (60 for 0.1.0).

**Secrets:** source JDBC and ADW passwords come from OCI Vault by secret OCID; the ADW wallet is downloaded from Object Storage to `/tmp/prod/wallet` at runtime. No secret is needed in this repo.

## 8. How it is run

1. **Test locally:** `cd runner && python -m pytest tests -q`.
2. **Build:** bump `VERSION`, `python build_batch_script.py` -> `dist/batch_ingestion-{v}.py` (prints sha256; deployed versions are refused).
3. **Deploy:** `python batch_test.py --version {v} upload --confirm`, then `create-app --confirm` (new path and new app; never overwrites).
4. **Start:** `batch_test.py start --project P --part k/N ... --confirm`, or a backfill: `start --version 0.3.3 --job-dates-file f.csv --ingestion-version V --postprocess-only --confirm`. Refuses while the pool is busy unless `--allow-busy`.
5. **Follow:** `watch {run_ocid}`, `logs {run_ocid}` (reads `BATCH_SUMMARY`). Validate with `runner/sql/validate_batch_test.sql`.
6. **Nightly:** the EDPSPARK launcher starts group runs on 0.3.0; the Airflow commit-error sensor uses 0.3.2. Neither is defined in this repo.

## 9. Rules and known limitations

- PROD writes only with `--confirm` or a named go; everything else read-only.
- New objects only: a new version gets a new script path and a new Data Flow app; the nightly route is never changed by these tools.
- Backfill refused if the RAW slice has data or `_temporary`, or the `_DELTA` slice is empty.
- Backfills run in daytime and must end before the 20:00 local DWH freshness gate.
- One ingestion version per run; a table appears at most once per run.
- Spark 3.5.0 "Authorized committer" errors still fail individual slices; they are re-run after the slice is checked clean.
- `batch_test.py` accepts versions 0.1.0, 0.2.0, 0.3.0, 0.3.1, 0.3.3 but not 0.3.2 (0.3.2 is started by the Airflow sensor).
