"""Project DAG of DAILY_03 (pilot of the PROD loads migration, step 3).

Shape, tasks and rules: edp_project_lib.build_project_dag; parameters: edp_project_lib.PROJECTS["DAILY_03"].
Takeover and rollback are rows in ETLUSER.EDP_DWH_OWNER plus the group's DI schedule
(docs/Project_Migration_Runbook.md),
never a code change: without a row for DAILY_03 the DAG runs in shadow (reads only, compares with the 04:00 pass).
dags/ (SIT) and infra/prod/dags/ (PROD) hold the same file. PROD: installed by infra/prod/setup_prod_vm.sh (phase dags).
"""
from __future__ import annotations

import sys
from pathlib import Path

# Branch block (README, "Creating a new DAG"): from a feature-branch checkout /opt/airflow/branches/<b>/ the DAG gets
# its own id <dag_id>__<b>, no schedule, and the branch's dbt checkout when there is one.
_FILE = Path(__file__).resolve()
BRANCH = _FILE.parents[1].name if _FILE.parents[2] == Path("/opt/airflow/branches") else None
_DBT_BRANCH = Path("/opt/dbt/branches") / (BRANCH or "-")
DBT_PROJECT_DIR = str(_DBT_BRANCH) if BRANCH and _DBT_BRANCH.is_dir() else "/opt/dbt/dbt_edp"
DBT_ENV = {"DBT_PROJECT_DIR": DBT_PROJECT_DIR} if BRANCH else None   # dbt-run's default is main

# The shared modules from this file's own folder first, so a branch checkout runs its own copy, not main's.
if str(_FILE.parent) not in sys.path:
    sys.path.insert(0, str(_FILE.parent))

from edp_project_lib import PROJECTS, build_project_dag  # noqa: E402

dag = build_project_dag(PROJECTS["DAILY_03"], branch=BRANCH, dbt_env=DBT_ENV)
