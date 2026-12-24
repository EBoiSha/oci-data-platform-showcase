# Airflow for the data platform

The DAGs that launch ingestion, run the MERGE scripts and build dbt models, and the files that install Airflow 3.3
(LocalExecutor, PostgreSQL 16 for metadata, four systemd services) on its VMs. Names, addresses and hosts are
placeholders. dbt itself lives in [`transformation/dbt`](../../transformation/dbt).

## Layout

| Path | Content |
|---|---|
| `dags/` | DAG files and the project library |
| `docs/` | Generic runbooks: operate a project DAG, migrate a project |
| `infra/systemd/`, `infra/nginx/`, `infra/gateway/` | Service definitions, HTTPS front, gateway deployments |
| `infra/airflow.env.template` | All settings, with placeholders for secrets |
| `infra/deploy/vm_git.sh` | Git working copies on the VM: `main` and one checkout per feature branch |
| `infra/prod/` | Setup of the production HA pair ([README](infra/prod/README.md)) |
| `tests/` | Tests of the DAG logic. `test_project_logic.py` needs no Airflow and runs in CI |

## DAGs

| DAG | Schedule | Purpose |
|---|---|---|
| project DAGs (`edp_project_lib.py`, example `edp_project_daily_03.py`) | per project | Launch the ingestion group, wait on the audit table, run the project's MERGEs in dependency order, build dbt models, report |
| `edp_commit_error_watch` → `edp_commit_error_backfill` | continuous | Find Spark commit errors in the audit table and re-make the lost RAW slice, once per event; report-only by default |
| `edp_key_count_test` | nightly | Distinct MERGE keys of each BASE table against the same key in its source, read as of the ingestion time |
| `edp_vm_reload` | manual | Reload RAW tables from their source with a WHERE window, without Spark ([`ingestion/vm-backfill`](../../ingestion/vm-backfill)) |
| `edp_realtime_pilot` | every 15 min | One near-real-time cycle per pilot table ([`realtime`](../../realtime)) |
| `edp_dwh_rerun` | 08:45 | Re-runs the MERGE targets that did not load in the night |
| `edp_smoke_dbt_debug` | manual | Prove that Airflow can run dbt and reach the warehouse |

## Rules for a DAG

- **dbt runs only through its wrapper** `dbt-run`, which loads the settings and takes a build lock, so a scheduled and
  a manual build never write to the same schema at once.
- **No retry on a task that starts an ingestion:** a retry would ingest again.
- **No secrets in DAG files.** Database access goes through an Airflow connection with its own instance wallet.
- **New DAGs start paused.** With `catchup=False`, deploying or unpausing does not start a run.
- **Every DAG file carries the branch block** (`_FILE` … `DBT_ENV`). On `main` the file is the scheduled DAG. In a
  feature-branch checkout the same file becomes `<dag_id>__<branch>` without a schedule, so a branch copy can never
  take over the scheduled DAG.

## Starting ingestion

Airflow holds neither the ETL owner's password nor a cloud credential. It calls definer's-rights procedures in the
warehouse, which create the OCI Data Integration task runs with the database's resource principal:

| Procedure | Does |
|---|---|
| launch group | starts every active table of an allowlisted project; refuses while one of its jobs is `RUNNING` |
| launch backfill | re-checks the commit-error event in the audit table itself, then starts one backfill run |
| backfill status | answers only for runs the DAG started |

**Executor TCP keepalive.** Data Flow sets keepalive on the driver only, but the JDBC reads run on the executors. When
the network path drops a connection without a reset, a read waiting for its first row hangs until the table timeout.
Every run therefore sends the Oracle keepalive flags in `spark.executor.extraJavaOptions`; the read then fails after
about 10 minutes and Spark retries it.

## Access and network

Users open Airflow through a private API gateway. The gateway connects to nginx on 443 and checks its certificate
against an internal CA; nginx accepts only the gateway subnet and forwards to Airflow on loopback, and firewalld
applies the same rule.

## Deployment

`main` is what runs. Each change is tested in its own checkout on the test VM before its pull request:

```bash
vm-git branch <branch>                      # create or update the branch's checkouts
vm-git test branch <branch> tag:project_<x> # dbt build from the branch
vm-git test dag <dag_id>__<branch>          # one run of the branch DAG
vm-git update dbt|airflow                   # after the merge: shared working copy to the head of main
vm-git branch-remove <branch>
```

Changing commands take a deploy lock, dbt builds queue on the build lock, and `update` refuses local edits, then
verifies `dbt debug`, the DAG list and import errors.
