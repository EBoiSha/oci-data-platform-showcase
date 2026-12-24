#!/bin/bash
# Installs the VM reload tool of batch-runner (tools/vm_backfill) for the DAG edp_vm_reload, on VM 1 and VM 2.
#
#   git -C edp-backfill archive --format=tar.gz -o vm_backfill.tgz <ref> tools/vm_backfill
#   sudo bash install_vm_backfill.sh vm_backfill.tgz
#
# /opt/vm_backfill   the tool, root-owned and read-only for airflow (the DAG runs it with /opt/realtime/.venv/bin/python)
# /opt/vm_backfill/vendor  python-tds (pure Python SQL Server client, pinned) for SQL Server sources; the venv is untouched
#                    (PYTDS_WHEEL=<file.whl> installs it from a file instead of PyPI)
# /var/tmp/vm_reload work folder of vm_raw_remake.py (airflow)
# /etc/edp/mssql     login env files of the SQL Server sources, NOT written here (secrets): per database
#                    <LOCATION>.env (CRM_DB, PHONE_DB, callcenter_db) with MSSQL_USER=... and MSSQL_PASSWORD=..., then
#                    chown root:airflow + chmod 640
# The previous copy is kept as /opt/vm_backfill.bak_<timestamp>. No config file and no secret is installed: the DAG
# writes the config per run (ADW login from the Airflow connection edp_prd_etluser).
set -euo pipefail
TGZ=${1:?usage: install_vm_backfill.sh <vm_backfill.tgz>}
DEST=/opt/vm_backfill
W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
tar xzf "$TGZ" -C "$W"
test -f "$W/tools/vm_backfill/vm_reload.py" || { echo "no tools/vm_backfill/vm_reload.py in $TGZ"; exit 2; }
if [ -d "$DEST" ]; then mv "$DEST" "$DEST.bak_$(date -u +%Y%m%dT%H%M%S)"; fi
mkdir -p "$DEST"
cp -r "$W/tools/vm_backfill/." "$DEST/"
rm -rf "$DEST"/__pycache__ "$DEST"/vmbf_config.json
/opt/realtime/.venv/bin/python -m pip install -q --disable-pip-version-check --no-deps --no-compile \
    --target "$DEST/vendor" "${PYTDS_WHEEL:-python-tds==1.17.1}"
chown -R root:root "$DEST"; find "$DEST" -type d -exec chmod 755 {} +; find "$DEST" -type f -exec chmod 644 {} +
command -v restorecon >/dev/null && restorecon -R "$DEST" || true
install -d -o airflow -g airflow -m 750 /var/tmp/vm_reload
install -d -o root -g airflow -m 750 /etc/edp/mssql
# smoke: the tool imports and parses its arguments with the Python the DAG uses (reads nothing)
sudo -u airflow /opt/realtime/.venv/bin/python -I "$DEST/vm_reload.py" --help | head -3
sudo -u airflow /opt/realtime/.venv/bin/python -I -c "import sys; sys.path.insert(0, '$DEST/vendor'); import pytds; print('python-tds ok')"
echo "installed $(ls "$DEST" | wc -l) files to $DEST"
