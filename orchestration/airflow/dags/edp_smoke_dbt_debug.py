"""PROD smoke test of the runtime. Manual only (no schedule); pause it again after a run.

1. dbt_debug        dbt-run debug: the airflow user runs dbt, dbt reaches the database as DBT_EDP.
2. regrant_raw      Airflow reaches the database as AIRFLOW_EDP (connection edp_prd_airflow) and calls
                    RAW_APP_SRCF.AIRFLOW_REGRANT_DBT('ORDER_INFO'): EdpSpark recreates the RAW
                    external table on every ingest and drops its grants.
3. dbt_check_target dbt-run run-operation edp_assert_target: the live session is on the prd database, user
                    and schema. (dbt_edp main has no smoke models any more, so "build -s smoke" would build nothing.)

Installed by infra/prod/setup_prod_vm.sh (phase dags) to /opt/airflow/dags on the PROD VMs; not part of
the SIT dags/ folder.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, BaseHook

CONN_ID = "edp_prd_airflow"
RAW_SCHEMA = "RAW_APP_SRCF"
RAW_TABLES = ["ORDER_INFO"]   # RAW table whose dbt grant the smoke run restores

log = logging.getLogger(__name__)


def _connect():
    """python-oracledb thin mode with Airflow's own PROD wallet (/opt/airflow/wallet, not dbt's).
    The wallet settings come from the connection's Extra (dsn, config_dir, wallet_location,
    wallet_password), as in SIT."""
    import oracledb

    conn = BaseHook.get_connection(CONN_ID)
    extra = conn.extra_dejson
    return oracledb.connect(
        user=conn.login,
        password=conn.password,
        dsn=extra["dsn"],
        config_dir=extra["config_dir"],
        wallet_location=extra["wallet_location"],
        wallet_password=extra["wallet_password"],
    )


def regrant_raw() -> None:
    with _connect() as db, db.cursor() as cur:
        cur.execute("select sys_context('USERENV', 'DB_NAME') from dual")
        db_name = cur.fetchone()[0]
        if db_name != "EXAMPLEDB_EDPPROD":
            raise RuntimeError(f"{CONN_ID} points at {db_name}, not the PROD database")
        for table in RAW_TABLES:
            cur.callproc(f"{RAW_SCHEMA}.AIRFLOW_REGRANT_DBT", [table])
            log.info("SELECT on %s.%s granted to DBT_EDP", RAW_SCHEMA, table)


with DAG(
    dag_id="edp_smoke_dbt_debug",
    start_date=datetime(2026, 11, 1),
    schedule=None,  # manual only
    catchup=False,
    max_active_runs=1,
    tags=["edp", "smoke"],
):
    dbt_debug = BashOperator(task_id="dbt_debug", bash_command="/opt/dbt/bin/dbt-run debug")
    regrant = PythonOperator(task_id="regrant_raw", python_callable=regrant_raw)
    dbt_build = BashOperator(
        task_id="dbt_check_target",
        bash_command="/opt/dbt/bin/dbt-run run-operation edp_assert_target",
        execution_timeout=timedelta(minutes=30),
    )

    dbt_debug >> regrant >> dbt_build
