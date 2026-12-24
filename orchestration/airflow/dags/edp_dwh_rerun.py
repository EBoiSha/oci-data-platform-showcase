"""08:45 local re-run of tonight's MERGEs that did not load (successor of OLD-LOAD's 08:45 rerun pipeline).

Shape and rules: edp_project_lib.build_rerun_dag. It touches only projects whose MERGEs Airflow runs (merges "airflow",
or "switch" with the Airflow Variable edp_core_merges = airflow). PROD: installed by infra/prod/setup_prod_vm.sh (phase dags).
"""
from __future__ import annotations

import sys
from pathlib import Path

# Branch block (README, "Creating a new DAG"): from /opt/airflow/branches/<b>/ the DAG gets its own id and no schedule.
_FILE = Path(__file__).resolve()
BRANCH = _FILE.parents[1].name if _FILE.parents[2] == Path("/opt/airflow/branches") else None
if str(_FILE.parent) not in sys.path:
    sys.path.insert(0, str(_FILE.parent))

from edp_project_lib import build_rerun_dag  # noqa: E402

dag = build_rerun_dag(branch=BRANCH)
