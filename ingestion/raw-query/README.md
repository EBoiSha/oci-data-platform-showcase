# edp-raw-query

Read-only Python queries on the EDP RAW layer: the parquet slices in OCI Object Storage (`prod` bucket,
`raw/<domain>/<source>/<table>/load_dt=<slice>/`), read directly with pyarrow. No SQL against the ADW external tables;
only the slices, row groups and columns a query needs are fetched. Runs on a laptop (OCI API key) or on an OCI VM
(instance principal).

## Install

Python 3.9 or newer.

```
git clone https://git.example.com/acme/edp-raw-query
cd edp-raw-query
python -m venv .venv && . .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install .                                       # + ".[adw]" for the optional ADW folder lookup
raw-query --help
```

Git over HTTPS asks for your OCI user name (`<tenancy>/<user>`) and an auth token (OCI Console, your profile, Auth
tokens).

## Access

Object Storage, read-only:
- **Laptop**: an OCI API key in `~/.oci/config` (as for the OCI CLI). `--profile` picks a profile,
  `--oci-config` another file. Your user needs `read objects` on bucket `prod`.
- **OCI VM**: instance principal (used automatically when there is no `~/.oci/config`, or with
  `--auth instance_principal`).

Where a table lives (the first that applies):
1. `--bucket prod --folder raw/app/core/amnd/`: no lookup at all.
2. `--catalog catalog.json` (or `$RAWQ_CATALOG`): a table-to-folder map. Someone with ADW access makes it once with
   `raw-query --export-catalog catalog.json` and shares it. It holds folder names only.
3. The cache `~/.cache/edp_raw_query/ctx.json` from earlier lookups.
4. One read-only query on `EDP_JOB_REGISTRY` (needs `pip install ".[adw]"` and an ADW login config, below).

ADW login config, `~/.config/edp_raw_query/adw.json` (or `--adw-config`, `$RAWQ_ADW_CONFIG`). Secrets stay in files
or environment variables, never in this file:
```json
{"dsn": "edpprod_high", "user": "ETLUSER", "password_file": "~/.secrets/adw.pw",
 "config_dir": "~/wallet_edpprod", "wallet_password_env": "ADW_WALLET_PWD", "ident": "your_name"}
```
`ident` labels the DB session (CLIENT_IDENTIFIER, MODULE, and PROGRAM/OSUSER in thin mode). A vm_backfill
`vmbf_config.json` works as is (its `adw` section is used).

## Use

```
raw-query RAW_APP_CORE.AMND --slices --slice-from 2026-11                      # slices, files, MB (listing only)
raw-query RAW_APP_CORE.AMND --schema                                         # column changes over the slices
raw-query RAW_APP_CORE.AMND --count --slice-from 2026-11-01                    # footers only, no data read
raw-query RAW_APP_CORE.AMND --filter "f('CONTRACT_NO') == 'C123'" --columns CONTRACT_NO,AMND_NO --show 20
raw-query RAW_APP_CORE.AMND --filter "f('AMND_DATE') >= datetime(2026,11,1)" --count-by LOAD_DT
raw-query RAW_APP_CORE.AMND --hash 0f3a...e1                                 # finds 1.0.0 and 2.x hashes
raw-query RAW_APP_CORE.AMND --filter "..." --latest-by CONTRACT_NO,AMND_NO --out amnd.parquet
raw-query RAW_APP_CORE.AMND --delta --last 1 --count                         # the _DELTA folder
```

Python:
```python
import edp_raw_query as rq
t = rq.query("RAW_APP_CORE.AMND", filter=rq.f("CONTRACT_NO") == "C123", columns=["CONTRACT_NO", "AMND_DATE"],
             slice_from="2026-11-01")          # pyarrow.Table; t.to_pandas() if pandas is installed
```

Filters: `== != < <= > >=`, `&` (and), `|` (or), `~` (not), `.isin([...])`, `.is_null()`, with brackets around each
comparison. Column names as stored (upper case). Decimals as `D('1.5')` (a plain `1` does not compare with
decimal(38,10)), timestamps as `datetime(...)`. Slices are chosen with `--slice-from`, `--slice-to` (prefix included:
`2026-11` = all of November), `--last N`, `--slice <load_dt>`.

Every result row carries:
- `LOAD_DT`: the slice it was read from.
- `EDP_ROW_HASH` as lowercase hex, and `EDP_HASH_FMT`: `1.0.0` (16 binary bytes in the file, Oracle STANDARD_HASH)
  or `2.x` (hex string in the file, Spark `md5(concat(coalesce(...)))`). The algorithms differ, so one source row
  has different hashes in 1.0.0 and 2.x slices.

Schemas change between slices: missing columns are NULL, differing types are widened or become strings. A slice that
lacks a filter column is skipped (`skipped_files`, as in SQL a comparison with NULL is never true); a filter that does
not fit a slice's types is listed in `errors`. Dates before 1582-10-15 in slices written with Spark's LEGACY rebase
(PROD) are read back as Spark reads them; `--no-rebase` shows them as stored.

The last line of every run is `RAWQ {...}` (rows, files, seconds, errors).

## Performance

Cost is per part file (one footer read each), not per GB. A hash column over tens of
thousands of files takes minutes at a few hundred MB of RAM; a few slices with a filter take seconds. Narrow with `--slice-from` / `--last`. Memory guard `--max-rss-gb` (default 4), result guard `--max-rows`
(default 5M; use `--count` / `--count-by` for more). From a laptop every GET crosses the WAN: expect it to be slower
than on the VM.

`--out` files are copies of the data: treat them like the source.

## Tests

```
pip install ".[test]" && python -m pytest -q
```
Offline, on a synthetic RAW folder (1.0.0 and 2.x slices, schema drift, LEGACY dates, catalog, CLI).
