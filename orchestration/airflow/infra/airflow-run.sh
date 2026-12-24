#!/usr/bin/env bash
# Command-line entry point for Airflow on the VM, installed as /opt/airflow/bin/airflow-run.
# Loads the same settings the systemd services use, then runs the airflow CLI.
#   sudo -u airflow /opt/airflow/bin/airflow-run <command>
set -euo pipefail
set -a; . /etc/sysconfig/airflow; set +a
exec /opt/airflow/.venv/bin/airflow "$@"
