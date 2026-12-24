"""Near-real-time pilot: one window-reconciliation cycle per pilot table every 15 minutes.

Each task runs /opt/realtime/bin/rt-run <table> (repository edp-realtime, its own virtual environment under
/opt/realtime, installed by edp-realtime infra/setup_vm.sh):
  Phase A  key + row hash over the table's window on CORE standby (read-only, user EDPUSER, /opt/realtime/.env)
  diff     against the table's last snapshot in Object Storage (bucket prod, prefix realtime/)
  Phase B  full rows of the new/changed keys only
  writes   changes as Parquet + the new snapshot + metrics, all under realtime/<OWNER>/<TABLE>/
With /opt/realtime/adw.env in place the cycle also appends its changes to LIVE_BASE.LIVE_* in the warehouse. A task fails when its table's cycle ends in ERROR; the next run tries again.

Created paused. One run at a time, no catch-up, a run never outlasts its 15-minute slot; at most four tables
read the source at the same time. Installed by infra/prod/setup_prod_vm.sh (phase dags) to /opt/airflow/dags.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

RT_RUN = "/opt/realtime/bin/rt-run"

# Must match edp-realtime config/tables_pilot.yaml (windows and keys live there).
TABLES = ["SRCC.CASE_ITEMS", "SRCC.ACTIVITIES", "SRCC.REQUEST_TYPES"]

with DAG(
    dag_id="edp_realtime_pilot",
    start_date=datetime(2026, 11, 13),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    dagrun_timeout=timedelta(minutes=14),
    is_paused_upon_creation=True,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=12)},
    tags=["edp", "realtime", "poc"],
):
    for table in TABLES:
        BashOperator(task_id=table.lower().replace(".", "__"), bash_command=f"{RT_RUN} {table}", cwd="/tmp")
