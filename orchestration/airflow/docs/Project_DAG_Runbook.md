# Runbook: project DAG (ingestion → RAW → BASE with dbt)

How to set up and operate a project DAG that starts a project's ingestion, waits for it, restores
dbt's read access to the recreated RAW tables, builds the project's dbt models and reports the
result. The DAG file and the database scripts hold the concrete values; this runbook uses the
placeholders below.

The work follows the Feature Branch workflow: one branch, with the same name in the dbt and the
Airflow repository, tested in its own checkouts on the VM, then merged to `main` through pull
requests. The shared working copies and the scheduled DAGs stay on `main` throughout.

## Parameters

| Placeholder | Meaning | Where the value is |
|---|---|---|
| `<DAG_ID>` | Airflow DAG id | `dag_id` in the DAG file |
| `<PROJECT_ID>` | Ingestion project (registry `PROJECT_ID`) | `PROJECT_ID` in the DAG file |
| `<RAW_SCHEMA>` | Schema owning the project's RAW external tables | `RAW_SCHEMA` in the DAG file |
| `<DBT_TAG>` | dbt tag of the project's models | `DBT_SELECT` in the DAG file |
| `<REGISTRY_SCHEMA>` | Owner of the ingestion registry, audit table and launcher | database scripts |
| `<AUDIT_TABLE>` | Ingestion audit table (`<REGISTRY_SCHEMA>.<table>`) | database script 01 |
| `<BRANCH>` | Feature branch, same name in both repositories (`feature/<short-name>`) | git |
| `<B>` | `<BRANCH>` with `/` as `-`: checkout folder name and DAG id suffix | derived |
| `<LAUNCH_PROC>` | `<REGISTRY_SCHEMA>.AIRFLOW_LAUNCH_PROJECT` | database script 02 |
| `<REGRANT_PROC>` | `<RAW_SCHEMA>.AIRFLOW_REGRANT_DBT` | database script 03 |
| `<AIRFLOW_DB_USER>` | Database user Airflow connects as | database script 01 |
| `<DBT_DB_USER>` | Database user and schema dbt builds into | dbt settings |
| `<CONN_ID>` | Airflow connection id | `CONN_ID` in the DAG file |
| `<TNS_ALIAS>` | TNS alias in the wallet's `tnsnames.ora` | wallet |
| `<DB_NAME>` | Database name (`sys_context('userenv','db_name')`) | database |
| `<TZ>` | Time zone of the audit table and of Airflow schedules | Airflow settings |

## 1. Set up

### 1.1 Database objects

The scripts live on `<BRANCH>` in the Airflow repository, one folder per project
(`infra/db/<project>/`, numbered within the folder, so branches never clash). Run as a DBA user
(needs `CREATE USER`, `CREATE ANY PROCEDURE`, `GRANT ANY OBJECT PRIVILEGE`), in this order:

1. `infra/db/01_…` as a script (prompts for the password of `<AIRFLOW_DB_USER>`; keep it for
   1.4).
2. `infra/db/02_…`: `<LAUNCH_PROC>`, definer's rights, project allowlist.
3. `infra/db/03_…`: `<REGRANT_PROC>`, definer's rights, table allowlist, first grants.

Each script ends with verification queries; compare with its `expect:` comments.

### 1.2 dbt models on the branch

On a laptop: create `<BRANCH>` from `main` in the dbt repository, add the project's models with
the tag `<DBT_TAG>`, commit and push. On the VM:

```bash
vm-git branch <BRANCH>                          # checkout /opt/dbt/branches/<B>; dbt debug + ls
vm-git test branch <BRANCH> tag:<DBT_TAG>       # first build: full load into <DBT_DB_USER>
vm-git test branch <BRANCH> tag:<DBT_TAG>       # again: nothing new to merge
```

Expected: everything `PASS` / `OK`; the second build merges 0 rows. Every build waits for the
shared build lock, so it never runs at the same time as a scheduled build. After each push of a
fix, run `vm-git branch <BRANCH>` again before testing.

### 1.3 Airflow's own wallet

Airflow connects with its own instance wallet in `/opt/airflow/wallet`, readable only by the
`airflow` user, never with dbt's wallet.

1. **Download** an **instance wallet** of the database (cloud console → database → Database
   connection → Instance wallet → Download wallet) with a new password used only by Airflow.
   Not a regional wallet: it opens every Autonomous Database in the region.
2. **Copy** the zip to the VM.
3. **Install** (thin mode needs only `tnsnames.ora` and `ewallet.pem`):

   ```bash
   sudo install -d -o airflow -g airflow -m 0700 /opt/airflow/wallet
   sudo unzip -j -o ~/Wallet_*.zip tnsnames.ora ewallet.pem -d /opt/airflow/wallet
   sudo chown airflow:airflow /opt/airflow/wallet/*
   sudo chmod 0600 /opt/airflow/wallet/*
   rm ~/Wallet_*.zip
   sudo ls -l /opt/airflow/wallet                                     # 2 files, airflow airflow, -rw-------
   sudo grep -oiE '^[a-z0-9_]+_low' /opt/airflow/wallet/tnsnames.ora  # <TNS_ALIAS>
   ```

4. **Test the login as `airflow`:**

   ```bash
   read -rsp 'DB password: ' AF_PW; echo
   read -rsp 'Wallet password: ' WL_PW; echo
   sudo -u airflow AF_PW="$AF_PW" WL_PW="$WL_PW" /opt/airflow/.venv/bin/python - <<'PY'
   import os, oracledb
   with oracledb.connect(user="<AIRFLOW_DB_USER>", password=os.environ["AF_PW"], dsn="<TNS_ALIAS>",
                         config_dir="/opt/airflow/wallet", wallet_location="/opt/airflow/wallet",
                         wallet_password=os.environ["WL_PW"]) as db:
       print(db.cursor().execute("select user, sys_context('userenv','db_name') from dual").fetchone())
   PY
   ```

   Expected: `('<AIRFLOW_DB_USER>', '<DB_NAME>')`. Keep the shell open for 1.4.

### 1.4 Airflow connection

```bash
sudo -u airflow AF_PW="$AF_PW" WL_PW="$WL_PW" bash -c '
  /opt/airflow/bin/airflow-run connections add <CONN_ID> \
    --conn-type oracle --conn-login <AIRFLOW_DB_USER> --conn-password "$AF_PW" \
    --conn-extra "{\"dsn\": \"<TNS_ALIAS>\", \"config_dir\": \"/opt/airflow/wallet\", \"wallet_location\": \"/opt/airflow/wallet\", \"wallet_password\": \"$WL_PW\"}"'
unset AF_PW WL_PW
```

The Extra holds the wallet password. Check that both fields are stored encrypted (expect `t | t`):

```bash
sudo -u postgres psql airflow_db -c "select conn_id, is_encrypted, is_extra_encrypted from connection where conn_id = '<CONN_ID>'"
```

### 1.5 The DAG on the branch

On a laptop: on `<BRANCH>` in the Airflow repository, add `dags/<DAG_ID>.py` with the branch
block copied unchanged from an existing DAG (repository README, "Creating a new DAG"), commit
and push. On the VM:

```bash
vm-git branch <BRANCH>                          # checkout /opt/airflow/branches/<B>; lists <DAG_ID>__<B>
sudo -u airflow /opt/airflow/bin/airflow-run dags unpause <DAG_ID>__<B>   # a branch DAG has no schedule
vm-git test dag <DAG_ID>__<B>                   # one run, followed to the end
```

The branch DAG runs the real ingestion and builds from the branch's dbt checkout. Run it outside
the schedule of any DAG that ingests the same tables.

### 1.6 Merge and schedule

1. Open one pull request per repository, citing the test runs; a maintainer other than the
   author approves; squash merge.
2. On the VM:

   ```bash
   vm-git update dbt
   vm-git update airflow                         # <DAG_ID> appears from main, paused
   vm-git branch-remove <BRANCH>
   ```

3. Trigger `<DAG_ID>` manually until two or three runs are clean (2.1), then unpause it: its
   schedule starts at the next scheduled time.

## 2. Operate

### 2.1 Run and watch

```bash
sudo -u airflow /opt/airflow/bin/airflow-run dags trigger <DAG_ID>
sudo -u airflow /opt/airflow/bin/airflow-run dags list-runs <DAG_ID>
sudo find /opt/airflow/logs -path '*dag_id=<DAG_ID>*' -name '*.log'   # task logs
```

`launch_ingestion` takes about 30 s per table. The first audit rows can take about 10 minutes
when the compute pool keeps no idle nodes and has to start them first; the sensor's 2-hour
timeout leaves room for that.

Ingestion progress in the database (`START_TIME` is in `<TZ>`):

```sql
select table_name, run_status, start_time, end_time, target_count, error_message
  from <AUDIT_TABLE>
 where table_name like '<PROJECT_ID>.%' and start_time > sysdate - 1
 order by start_time desc;
```

Trigger manually until two or three runs are clean; the schedule (in `<TZ>`) is in the DAG file
and starts when the DAG is unpaused.

### 2.2 When a task fails

| Task | Error | Meaning and action |
|---|---|---|
| `launch_ingestion` | ORA-20902 `… still RUNNING; not launching` | A job of the project is still running (or died while `RUNNING` in the last 6 hours). Check the audit query and the integration task runs; trigger again when finished |
| `launch_ingestion` | ORA-20901 `… not on the allowlist` | The project is not in the allowlist of `<LAUNCH_PROC>` |
| `launch_ingestion` | any cloud / `DBMS_CLOUD` error | The launch from the database to the integration service failed. Nothing started if no audit row appeared |
| `wait_for_ingestion` | `Ingestion failed: …` | An audit row is `ERROR`; the message is in the log and in `ERROR_MESSAGE`. Fix the cause, then trigger the DAG again (it re-ingests the project) |
| `wait_for_ingestion` | timeout after 2 hours | A table never reached `SUCCESS`. Check the project's integration task runs |
| `regrant_raw` | ORA-20911 `… not on the allowlist` | The project has an active RAW table that `<REGRANT_PROC>` does not allow. Check whether the table belongs in the project |
| `regrant_raw` | ORA-06564 `object <directory> does not exist` | The RAW schema reads the external tables' directory only through a role, which is off inside the procedure. Grant `READ` on that directory to the RAW schema directly (database script 03) |
| `dbt_build` | ORA-00942 on a `<RAW_SCHEMA>` table | `<DBT_DB_USER>` lost its grant (ingestion without `regrant_raw`). Re-run from `regrant_raw` (2.3) |
| `dbt_build` | `flock` timeout | Another build held the lock for more than an hour |
| `report` | `dbt did not run in this DAG run` | An earlier task failed; look at that task |
| `report` | `dbt reported … error/fail/skipped` | The model or test names are in the log; details in the `dbt_build` log |

### 2.3 Re-run only the dbt part

When ingestion succeeded but a later task failed, clear `regrant_raw` and its downstream tasks
instead of triggering a new run (which would ingest again). The logical date is in
`dags list-runs`:

```bash
sudo -u airflow /opt/airflow/bin/airflow-run tasks clear <DAG_ID> \
  -t '^(regrant_raw|dbt_build|report)$' -s '<logical date>' -e '<logical date>' -y
```

### 2.4 Wallet expiry

From six weeks before the wallet expires, the database sends a weekly notice to its notification
e-mail. Download a new instance wallet, repeat 1.3 steps 1–3, and update the connection (1.4) if
the wallet password changed. A wallet **rotation** voids all instance wallets of the database,
dbt's included; a download invalidates nothing.

## 3. Documentation

- Airflow CLI (`connections add`, `dags trigger`, `tasks clear`): https://airflow.apache.org/docs/apache-airflow/3.3.2/cli-and-env-variables-ref.html
- Airflow sensors (reschedule mode): https://airflow.apache.org/docs/apache-airflow/3.3.2/core-concepts/sensors.html
- Autonomous Database wallets: https://docs.oracle.com/en/cloud/paas/autonomous-database/serverless/adbsb/connect-download-wallet.html
- Wallet rotation: https://docs.oracle.com/en/cloud/paas/autonomous-database/serverless/adbsb/wallet-rotate.html
- python-oracledb `connect()`: https://python-oracledb.readthedocs.io/en/latest/api_manual/module.html
- flock: https://man7.org/linux/man-pages/man1/flock.1.html
