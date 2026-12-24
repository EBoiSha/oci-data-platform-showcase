#!/usr/bin/env bash
# The single entry point for dbt on this VM: SSH sessions and OCI Run Command
# both call it, so the two behave identically. Installed as /opt/dbt/bin/dbt-run.
set -euo pipefail

# Group-writable output: opc (SSH) and ocarun (Run Command) rewrite the same
# docs/target/ and logs/ files.
umask 0002

DBT_HOME="${DBT_HOME:-/opt/dbt}"
if [ ! -f "$DBT_HOME/.env" ]; then
  echo "dbt-run: $DBT_HOME/.env not found - the VM is not set up yet." >&2
  echo "Run first:  bash ~/dbt_edp/infra/setup_dbt_vm.sh   then use $DBT_HOME/bin/dbt-run" >&2
  exit 1
fi
set -a
. "$DBT_HOME/.env"
set +a

# Without a usable WALLET_PASSWORD, python-oracledb hands OpenSSL no password
# for the encrypted ewallet.pem. OpenSSL then prompts on the terminal and
# swallows Ctrl-C, and the TNS alias's retry_count=20 re-prompts on each retry.
# Open the PEM here with an explicit password, which can never prompt.
if [ -f "${WALLET_LOCATION:-}/ewallet.pem" ]; then
  "$DBT_HOME/.venv/bin/python" - <<'PY' || exit 1
import os, ssl, sys
pem = os.path.join(os.environ["WALLET_LOCATION"], "ewallet.pem")
try:
    ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT).load_cert_chain(pem, password=os.environ.get("WALLET_PASSWORD", ""))
except ssl.SSLError:
    sys.exit(f"dbt-run: cannot open {pem} with WALLET_PASSWORD from {os.environ.get('DBT_HOME', '/opt/dbt')}/.env.\n"
             "Set WALLET_PASSWORD to the password chosen when the wallet was downloaded "
             "(single-quoted if it contains $ ` \\ or spaces).")
PY
fi

# DBT_PROJECT_DIR: a feature-branch checkout (/opt/dbt/branches/<branch>, see vm_git.sh
# branch); default the main working copy.
cd "${DBT_PROJECT_DIR:-$DBT_HOME/dbt_edp}"
export DBT_TARGET_PATH=docs/target

# One build of DBT_EDP at a time (manual, Airflow, CD, any branch checkout): commands
# that run SQL against the target wait for the build lock. DBT_LOCK_WAIT seconds, then
# fail. Only a build into a schema of its own (CI) may skip it with DBT_NO_LOCK=1.
case "${1:-}" in
  build|run|test|seed|snapshot|retry|run-operation|docs|source)
    if [ -z "${DBT_NO_LOCK:-}" ]; then
      exec flock --wait "${DBT_LOCK_WAIT:-3600}" "$DBT_HOME/build.lock" \
        "$DBT_HOME/.venv/bin/dbt" "$@"
    fi
    ;;
esac
exec "$DBT_HOME/.venv/bin/dbt" "$@"
