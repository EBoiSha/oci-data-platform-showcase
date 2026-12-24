# Project migration runbook (one PROJECT_ID)

Moves one project's nightly ingestion launch and DWH MERGEs from OCI DI + the old MERGE pipeline to its Airflow project
DAG. The SQL of the MERGE scripts does not change. Every PROD write and every schedule switch needs a go.

## Code (branch `feature/mig-<id>`, `:` written as `_`)
1. `edp_project_lib.py`, `PROJECTS`: add the project (schedule = the group's DI slot, ingestion timeout, merge levels),
   in `dags/` (SIT) and `infra/prod/dags/` (PROD) alike; the two copies differ only on the `# ENV` lines.
2. `edp_project_<id>.py`: copy `edp_project_daily_03.py` in both folders, change the key in `PROJECTS[...]`.
3. PR; merge; PROD: deploy the package and run `infra/prod/setup_prod_vm.sh dags` on both VMs (it installs the flat
   `infra/prod/dags/*.py`, no subfolders). The DAG starts paused.
Prerequisite (once, PROD): `infra/prod/db/project_dags/01_shadow_grant_prd.sql` (ETLUSER).

## Shadow (3 nights; the project is NOT in `ETLUSER.EDP_DWH_OWNER`)
- Unpause the DAG (Airflow 3 creates today's slot run at once: in shadow that run only reads). It launches nothing; it senses the DI-scheduled ingestion, computes the MERGE list, waits for the
  04:00 / 08:45 passes and fails the run when its plan differs from what they ran (`report` log: `PROJECT REPORT`).
- Exit: 3 green nights.

## Takeover (go)
0. Once: `infra/prod/db/project_dags/02_takeover_objects_prd.sql` (ETLUSER): owner table, `AIRFLOW_LAUNCH_GROUP`, grants.
   The launcher values are those of DI SQL task edpspark-batch-launcher-1.0.0 (groups with ingestion version 1.0.0).
1. Disable the group's DI task schedule `TASK_<id>_BATCH` (flag only; save the object first).
2. `03_own_<id>.sql`: `INSERT INTO ETLUSER.EDP_DWH_OWNER (PROJECT_ID, NOTE) VALUES ('<id>', '<ticket>'); COMMIT;`
3. The next run launches the group itself (`AIRFLOW_LAUNCH_GROUP`), runs the MERGEs through `RUN_MERGE_WITH_DEPS`.
   Until OLD-LOAD is switched off (below), the 04:00 / 08:45 passes run the same scripts again (MERGE on the
   same rows, no new data).
- Exit: 1 clean night per rollout batch (all tables LOADED, all MERGEs SUCCESS, report green).

## Core cluster: MERGEs in Airflow behind a switch (`merges="switch"`)
The batch B core cluster (DAILY_00, 00:00_V2, 01, 01:00_V2, 02, 20:00) reads tables of each other's projects
(`DEPENDENT_TO` across projects). Airflow Variable
`edp_core_merges` decides at run time: `airflow` = the DAG runs the MERGEs, `legacy` (default, or unset) = the 04:00 /
08:45 passes run them and the DAG only checks the plan. With `airflow`:
- a target with upstreams of other projects waits in its merge task until each has a SUCCESS MERGE tonight (since
  20:00 local the day before; any run). Not yet: the try ends, the next comes in 10 min (no runner call, no audit
  row). Upstream failed tonight: the task fails. Still waiting at 08:30 local: the task fails.
- a refusal because the target or an upstream is BUSY is retried; a failed in-project upstream leaves only its
  dependents out (`targets_l<k>` runs `all_done`), the rest of the level still runs.

## notifyJob after each MERGE (hard-delete trigger)
After every MERGE the runner ran (SUCCESS or ERROR; not after a refusal) the merge task posts
`{"jobName": "<target>", "value": "0"}` to `NOTIFY_URL` (PROD only; SIT `None`), as the OLD-LOAD pipeline task
NOTIFY_AFTER_MERGE did. 4 tries (0 / 30 / 60 / 120 s). A failed call never re-runs the MERGE; it is
listed in the project report and the run goes red. Airflow Variable `edp_dwh_notify` = `on` switches it on
(default off). It starts the hard-delete flow.

## 08:45 re-run (`edp_dwh_rerun`)
Successor of the DI schedule MERGE_RERUN_PIPELINE: scripts of the projects whose MERGEs Airflow runs, RAW
source loaded tonight, no SUCCESS MERGE tonight, not RUNNING; once more in dependency order (8 levels), same merge
task (runner + notifyJob). A script whose upstream neither loaded nor runs again is left out.

## Switching off OLD-LOAD (one step, with go)
1. Deployed code with `edp_dwh_notify` = off and `edp_core_merges` = legacy changes nothing.
2. After both legacy passes ended (about 12:00 local): save and disable the DI schedules
   MERGE_MAIN_PIPELINE (04:00) and MERGE_RERUN_PIPELINE (08:45) of the old load application;
   set `edp_dwh_notify` = on and `edp_core_merges` = airflow; unpause `edp_dwh_rerun`.
   notifyJob must never come from both (double hard-delete start) nor from neither (none): same hour.
- Rollback (minutes, no deploy): `edp_dwh_notify` = off, `edp_core_merges` = legacy, pause `edp_dwh_rerun`,
  re-enable both DI schedules from the saved objects.

## Launch without OCI Data Integration (`launch="dataflow"`)
Default `launch="di"`: `AIRFLOW_LAUNCH_GROUP` calls the group's launcher, which creates one DI task run per part of
DI task edpspark-batch_ingestion-0.3.0-b-long; that task only starts Data Flow app
prod-edpspark-batch_ingestion-0.3.0-b. With `launch="dataflow"` the DAG gets the guards and part arguments from
`ETLUSER.AIRFLOW_BATCH_PARTS` and submits one Data Flow run per part itself, with the settings of that DI task
(`DF_*` in `edp_project_lib.py`). `wait_ingestion` then also ends as soon as every run has ended.
0. Once: IAM policy for dynamic group `dg-example-vms` (read dataflow-application, manage dataflow-run,
   use dataflow-pool in `edp:dataflow-compartment`); `setup_prod_vm.sh pylibs` on both VMs (oci in Airflow's venv);
   `infra/prod/db/project_dags/06_batch_parts_prd.sql` (ETLUSER).
1. Per project: `_project(..., launch="dataflow")` in `PROJECTS`, merge, deploy (phase dags).
2. Check the first run: Data Flow runs `<id>_BATCH_P<k>of<n>_<date>` (tag `launched_by=airflow`), audit rows as before.
- Rollback: back to `launch="di"`, deploy. The project stays owned; nothing in the database changes.
- A group whose launcher would keep tables on per-table DI (`MAX_TABLE_MINUTES`) is refused (`ORA-20906`).

## Rollback (any time before the slot)
1. `DELETE FROM ETLUSER.EDP_DWH_OWNER WHERE PROJECT_ID = '<id>'; COMMIT;` (the DAG falls back to shadow)
2. Re-enable `TASK_<id>`.

## Re-run after a reload
Trigger the DAG with no conf outside the slot only when no job of the project runs: the launch procedure refuses a
project that started in the last 3 h (`ORA-20903`); to re-run MERGEs only, clear `select_merges` and its downstream
tasks of the night's run.
