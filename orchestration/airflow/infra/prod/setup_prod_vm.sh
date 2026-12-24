#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Set up a PROD dbt + Airflow VM (HA pair, see docs/architecture.md D1 and D2).
#
#   edp-vm-1  10.0.0.14  primary: PostgreSQL primary, Airflow services running
#   edp-vm-2  10.0.0.15  standby: PostgreSQL streaming replica, Airflow installed, services stopped
#
# The script finds its role from the VM's own IP. Run as opc from a copy of the airflow_edp repository
# (and, for phase dbt, the dbt_edp repository in ~/dbt_edp):
#
#   bash infra/prod/setup_prod_vm.sh preflight        read-only checks: OS, data volume, database, PyPI, peer
#   bash infra/prod/setup_prod_vm.sh data             format (only if empty) and mount the data volume on /data
#   bash infra/prod/setup_prod_vm.sh packages         OS packages, PostgreSQL 16 module, users airflow + group dbt
#   bash infra/prod/setup_prod_vm.sh postgres         VM 1: initialise PostgreSQL on /data, Airflow settings and secrets,
#                                                     replication role and slot.  VM 2: replica of VM 1 (needs sync-secrets)
#   bash infra/prod/setup_prod_vm.sh peer-key         VM 1: one-time key pair for the copy to VM 2; prints the public key
#   bash infra/prod/setup_prod_vm.sh peer-trust <key> VM 2: admit that key for opc, from VM 1's address only
#   bash infra/prod/setup_prod_vm.sh sync-secrets     VM 1: copy the Airflow settings and the replication password to
#                                                     VM 2 over that key, compare checksums, delete the key on VM 1
#   bash infra/prod/setup_prod_vm.sh peer-untrust     VM 2: remove the one-time key again
#   bash infra/prod/setup_prod_vm.sh airflow          Airflow 3.3.2 venv, wrapper, services. VM 1: migrate + start.
#                                                     VM 2: installed, services disabled until a failover
#   bash infra/prod/setup_prod_vm.sh dags             the PROD DAGs from infra/prod/dags to /opt/airflow/dags (also run by airflow)
#   bash infra/prod/setup_prod_vm.sh pylibs           extra packages the DAGs import (infra/prod/airflow-extra-requirements.txt)
#                                                     into Airflow's venv; stops before it would change an installed package
#   bash infra/prod/setup_prod_vm.sh dbt              dbt via dbt_edp/infra/setup_dbt_vm.sh with PROD settings and
#                                                     DBT_TARGET=prd (also in an existing .env); stops at the PROD
#                                                     wallet the first time
#   bash infra/prod/setup_prod_vm.sh tls              this VM's internal CA and nginx certificate; prints the CA
#                                                     certificate for the gateway CA bundle
#   bash infra/prod/setup_prod_vm.sh nginx            nginx site from infra/prod/nginx/airflow-prd.conf: Airflow and
#                                                     /airflow/dbt-docs/ (opened with the Airflow sign-in)
#   bash infra/prod/setup_prod_vm.sh docs             dbt docs: dbt-run docs generate --static (reads only) and install
#                                                     to /usr/share/nginx/dbt-docs; re-run to refresh
#   bash infra/prod/setup_prod_vm.sh users            VM 1: the personal Airflow accounts in infra/prod/airflow_users.csv
#                                                     (edpops_<name>), each with a random password nobody sees; never
#                                                     changes or deletes an existing account
#   bash infra/prod/setup_prod_vm.sh firewall         firewalld: 443 from the gateway subnet, 5432 from the peer VM
#   bash infra/prod/setup_prod_vm.sh verify           read-only: services, health, replication, dbt docs, listening ports
#
# Order: VM 1  preflight data packages postgres airflow tls nginx firewall verify
#        VM 2  preflight data packages airflow*  -> VM 1 peer-key -> VM 2 peer-trust -> VM 1 sync-secrets ->
#              VM 2 peer-untrust postgres airflow tls nginx firewall verify
#              (* the first airflow run on VM 2 installs the venv and stops at the missing settings)
#        then  dbt on both, once the PROD wallet and database user exist; then docs on both.
# Through OCI Run Command (user ocarun) each phase runs as opc:  sudo -u opc -H bash <this script> <phase>
# The code package is unpacked to /opt/edp-setup/{airflow_edp,dbt_edp} (readable by opc and ocarun).
#
# Every phase checks before it changes anything and can be re-run. It stops at the first problem with the
# instruction to fix it. Output goes to ~/prod_setup_logs/<phase>_<timestamp>.log as well: hand over that file.
# Secrets are generated on VM 1 and never displayed; they live only in /etc/sysconfig/airflow (root:airflow 0640),
# /root/.edp-prd-replication and /var/lib/pgsql/.pgpass (both 0600). People sign in with personal Airflow accounts
# (phase users); the first password of each is set by an Airflow admin in the UI, never on a command line.
# ---------------------------------------------------------------------------
set -euo pipefail

VM1_IP=10.0.0.14;  VM1_HOST=edp-vm-1
VM2_IP=10.0.0.15;  VM2_HOST=edp-vm-2
GW_HOST=examplegw.apigateway.eu-frankfurt-1.oci.customer-oci.com   # edp-gateway-prd
GW_SUBNET=10.0.1.0/27
ADW_HOST=exampleadb1.adb.eu-frankfurt-1.oraclecloud.com                               # PROD ADW private endpoint
ADW_IP=10.0.0.19

DATA_DEV=/dev/oracleoci/oraclevdb
DATA=/data
PGDATA=$DATA/pgsql/data
PG_SLOT=standby_prd_02
PGPASS=/var/lib/pgsql/.pgpass
REPL_FILE=/root/.edp-prd-replication

PY=python3.11
AF_VERSION=3.3.2
AF_CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-${AF_VERSION}/constraints-3.11.txt
AF_HOME=/opt/airflow
AF_VENV=$AF_HOME/.venv
AF_RUN=$AF_HOME/bin/airflow-run
AF_SYSCONF=/etc/sysconfig/airflow
AF_LOGS=$DATA/airflow/logs
AF_SERVICES="airflow-api airflow-scheduler airflow-dag-processor airflow-triggerer"
AF_HEALTH=http://127.0.0.1:8080/airflow/api/v2/monitor/health
AF_EXTRA_REQ=airflow-extra-requirements.txt                 # in infra/prod (phase pylibs)
DBT_HOME=/opt/dbt
DBT_SRC=${DBT_SRC:-/opt/edp-setup/dbt_edp}
[ -d "$DBT_SRC" ] || DBT_SRC=$HOME/dbt_edp
PEER_KEY=$HOME/.ssh/edp_peer_sync                      # one-time key, VM 1 -> VM 2, removed after sync-secrets
PEER_TAG=edp-prd-peer-sync
DOCS_DIR=/usr/share/nginx/dbt-docs                     # served at /airflow/dbt-docs/ (nginx alias)
DOCS_LOGIN="/airflow/auth/login/?next=/airflow/dbt-docs/"   # where nginx sends a visitor without an Airflow session
DOCS_RETIRED="/root/.edp-prd-dbt-docs /etc/nginx/dbt-docs.htpasswd"   # the former shared dbtdocs sign-in
DOCS_TARGET=$DBT_HOME/docs-target                      # dbt target path of the docs build (keeps target/ of the runs)

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)       # infra/prod
AF_USERS=$HERE/airflow_users.csv                      # personal Airflow accounts (phase users)
REPO=$(cd "$HERE/../.." && pwd)                           # airflow_edp

step() { echo; echo "==> $*"; }
ok()   { echo "    ok    $*"; }
info() { echo "    ..    $*"; }
die()  { echo "    STOP  $*" >&2; exit 1; }

MY_IP=$(hostname -I | tr ' ' '\n' | grep -E '^10\.0\.0\.' | head -1 || true)
case "$MY_IP" in
  "$VM1_IP") ROLE=primary; NN=01; MY_HOST=$VM1_HOST; PEER_IP=$VM2_IP ;;
  "$VM2_IP") ROLE=standby; NN=02; MY_HOST=$VM2_HOST; PEER_IP=$VM1_IP ;;
  *) die "this VM's address ($MY_IP) is neither $VM1_IP nor $VM2_IP: not a PROD dbt + Airflow VM" ;;
esac

PHASE=${1:-}
[ -n "$PHASE" ] || { sed -n '2,39p' "$0"; exit 1; }
LOG_DIR=$HOME/prod_setup_logs; mkdir -p "$LOG_DIR"
LOG=$LOG_DIR/${PHASE}_$(date +%Y%m%d_%H%M%S).log
exec > >(tee -a "$LOG") 2>&1
COMMIT=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null \
         || awk '$1=="airflow_edp"{print substr($3,1,7)}' "$REPO/../PACKAGE" 2>/dev/null || true)
echo "setup_prod_vm.sh $PHASE  on $MY_HOST ($MY_IP, $ROLE)  $(date -Is)  commit ${COMMIT:-n/a}"

sudo -n true 2>/dev/null || die "sudo without a password is needed (run as opc)"

settings_value() { sudo sed -n "s|^$1=||p" "$AF_SYSCONF" | head -1; }

# ---------------------------------------------------------------- phases
phase_preflight() {
  local fails=0
  step "Operating system and size"
  cat /etc/oracle-release; echo "    $(nproc) CPUs, $(free -g | awk '/Mem:/{print $2}') GB memory"
  step "Data volume"
  if [ -e "$DATA_DEV" ]; then
    ok "$DATA_DEV -> $(readlink -f $DATA_DEV), $(lsblk -dno SIZE "$(readlink -f $DATA_DEV)")"
  else echo "    FAIL  $DATA_DEV missing (attachment?)"; fails=$((fails+1)); fi
  mountpoint -q "$DATA" && ok "$DATA mounted" || info "$DATA not mounted yet (phase data)"
  step "PROD database private endpoint"
  local ip; ip=$(getent hosts "$ADW_HOST" | awk '{print $1}' || true)
  if [ "$ip" = "$ADW_IP" ]; then ok "$ADW_HOST -> $ip"; else echo "    FAIL  $ADW_HOST -> '${ip}' (expected $ADW_IP)"; fails=$((fails+1)); fi
  if timeout 5 bash -c "</dev/tcp/$ADW_IP/1522" 2>/dev/null; then ok "tcp/1522 open"; else echo "    FAIL  tcp/1522 to $ADW_IP"; fails=$((fails+1)); fi
  step "Package sources"
  for u in https://pypi.org/simple/apache-airflow/ "$AF_CONSTRAINTS"; do
    local c; c=$(curl -s -o /dev/null -m 15 -w '%{http_code}' "$u" || true)
    if [ "$c" = 200 ]; then ok "HTTP 200  $u"; else echo "    FAIL  HTTP $c  $u"; fails=$((fails+1)); fi
  done
  if sudo dnf -q makecache >/dev/null 2>&1; then ok "dnf repositories reachable"; else echo "    FAIL  dnf makecache"; fails=$((fails+1)); fi
  step "Peer VM $PEER_IP"
  if timeout 5 bash -c "</dev/tcp/$PEER_IP/22" 2>/dev/null; then ok "tcp/22 open"; else echo "    FAIL  tcp/22 to $PEER_IP"; fails=$((fails+1)); fi
  step "Result"
  [ "$fails" -eq 0 ] && ok "all pre-flight checks passed" || die "$fails check(s) failed"
}

phase_data() {
  step "Data volume on $DATA"
  local dev; dev=$(readlink -f "$DATA_DEV") || die "$DATA_DEV missing"
  [ -b "$dev" ] || die "$dev is not a block device"
  if mountpoint -q "$DATA"; then ok "$DATA already mounted"; df -h "$DATA"; return; fi
  local fstype; fstype=$(sudo blkid -s TYPE -o value "$dev" || true)
  if [ -z "$fstype" ]; then
    lsblk -no NAME "$dev" | tail -n +2 | grep -q . && die "$dev has partitions: not the empty data volume"
    findmnt -S "$dev" >/dev/null && die "$dev is mounted somewhere"
    info "formatting $dev ($(lsblk -dno SIZE "$dev")) as XFS, label edpdata"
    sudo mkfs.xfs -q -L edpdata "$dev"
  elif [ "$fstype" != xfs ]; then
    die "$dev carries a $fstype filesystem: expected XFS or an empty volume"
  else
    ok "$dev already formatted (XFS)"
  fi
  local uuid; uuid=$(sudo blkid -s UUID -o value "$dev")
  sudo mkdir -p "$DATA"
  if ! grep -q "UUID=$uuid" /etc/fstab; then
    sudo cp -p /etc/fstab "/etc/fstab.bak-$(date +%Y%m%d)"
    echo "UUID=$uuid $DATA xfs defaults,_netdev,nofail 0 2" | sudo tee -a /etc/fstab >/dev/null
  fi
  sudo systemctl daemon-reload
  sudo mount "$DATA"
  mountpoint -q "$DATA" || die "mount of $DATA failed"
  ok "mounted"; df -h "$DATA"
}

phase_packages() {
  step "OS packages"
  sudo dnf install -y -q "$PY" "$PY-pip" git nginx openssl tar policycoreutils-python-utils
  if ! rpm -q postgresql-server >/dev/null 2>&1; then
    sudo dnf module install -y -q postgresql:16/server
  fi
  rpm -q "$PY" git nginx postgresql-server
  rpm -q --qf '%{VERSION}\n' postgresql-server | grep -q '^16\.' || die "postgresql-server is not version 16"
  step "Users and groups"
  getent group dbt >/dev/null || sudo groupadd dbt
  id airflow >/dev/null 2>&1 || sudo useradd --system --home-dir "$AF_HOME" --shell /bin/bash airflow
  sudo usermod -aG dbt airflow
  sudo usermod -aG dbt opc
  id airflow
}

pg_unit_and_dirs() {
  sudo mkdir -p /etc/systemd/system/postgresql.service.d
  printf '[Service]\nEnvironment=PGDATA=%s\n' "$PGDATA" | sudo tee /etc/systemd/system/postgresql.service.d/10-pgdata.conf >/dev/null
  # PGDATA is on the block volume (_netdev): without this PostgreSQL starts before /data is mounted and fails on
  # boot ("Directory ... is missing or empty")
  printf '[Unit]\nRequiresMountsFor=%s\n' "$PGDATA" | sudo tee /etc/systemd/system/postgresql.service.d/20-wait-for-data.conf >/dev/null
  sudo systemctl daemon-reload
  sudo mkdir -p "$DATA/pgsql"
  sudo chown postgres:postgres "$DATA/pgsql"; sudo chmod 0700 "$DATA/pgsql"
  # A freshly formatted volume's root is unlabeled_t, which confined services (postgresql_t) may not even
  # search: label the whole data volume var_t, and the PostgreSQL tree postgresql_db_t. Among local rules the
  # one added last wins, so both are rewritten in this order every time: general first, specific last.
  local spec
  for spec in "$DATA/pgsql(/.*)?" "$DATA(/.*)?"; do sudo semanage fcontext -d "$spec" 2>/dev/null || true; done
  sudo semanage fcontext -a -t var_t "$DATA(/.*)?"
  sudo semanage fcontext -a -t postgresql_db_t "$DATA/pgsql(/.*)?"
  sudo restorecon -R "$DATA"
  [ "$(stat -c %C "$DATA/pgsql" | cut -d: -f3)" = postgresql_db_t ] || die "SELinux label of $DATA/pgsql is not postgresql_db_t"
}

write_pgpass() {   # both VMs: the replication password for postgres, for pg_basebackup and the standby
  local pw; pw=$(sudo cat "$REPL_FILE")
  printf '%s:5432:replication:replicator:%s\n%s:5432:replication:replicator:%s\n' "$VM1_IP" "$pw" "$VM2_IP" "$pw" \
    | sudo tee "$PGPASS" >/dev/null
  sudo chown postgres:postgres "$PGPASS"; sudo chmod 0600 "$PGPASS"
}

psql_su() { (cd /tmp && sudo -u postgres psql -v ON_ERROR_STOP=1 -qtA "$@"); }

phase_postgres() {
  pg_unit_and_dirs
  if [ "$ROLE" = primary ]; then
    step "PostgreSQL 16 primary on $PGDATA"
    if ! sudo test -f "$PGDATA/PG_VERSION"; then sudo postgresql-setup --initdb; fi
    sudo test -f "$PGDATA/standby.signal" && die "$PGDATA is a standby: refusing to use it as the primary"
    sudo systemctl enable --now postgresql

    step "Airflow settings and secrets ($AF_SYSCONF)"
    id airflow >/dev/null 2>&1 || die "user airflow missing: run phase packages first"
    if sudo test -f "$AF_SYSCONF"; then
      ok "exists, kept"
    else
      local tmp; tmp=$(mktemp)
      local dbpw fernet apisec jwt
      dbpw=$(openssl rand -hex 24)
      fernet=$(openssl rand -base64 32 | tr '+/' '-_')
      apisec=$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')
      jwt=$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')
      sed -e "s|@DB_PASSWORD@|$dbpw|" -e "s|@FERNET_KEY@|$fernet|" -e "s|@API_SECRET@|$apisec|" \
          -e "s|@JWT_SECRET@|$jwt|" -e "s|@GW_HOST@|$GW_HOST|" -e "s|@GW_SUBNET@|$GW_SUBNET|" \
          "$HERE/airflow.env.prod.template" > "$tmp"
      unset dbpw fernet apisec jwt
      grep -q '@[A-Z_]*@' "$tmp" && { rm -f "$tmp"; die "unfilled placeholder in the settings template"; }
      sudo install -o root -g airflow -m 0640 "$tmp" "$AF_SYSCONF"; rm -f "$tmp"
      ok "written (secrets generated here, not displayed)"
    fi
    if ! sudo test -f "$REPL_FILE"; then
      openssl rand -hex 24 | sudo tee "$REPL_FILE" >/dev/null; sudo chmod 0600 "$REPL_FILE"
    fi

    step "Roles, database, access rules"
    local dbpw; dbpw=$(settings_value AIRFLOW__DATABASE__SQL_ALCHEMY_CONN | sed -n 's|.*://airflow_user:\([^@]*\)@.*|\1|p')
    [ -n "$dbpw" ] || die "cannot read the database password from $AF_SYSCONF"
    if [ "$(psql_su -c "select 1 from pg_roles where rolname='airflow_user'")" != 1 ]; then
      psql_su -v pw="$dbpw" <<'SQL'
CREATE USER airflow_user WITH PASSWORD :'pw';
CREATE DATABASE airflow_db OWNER airflow_user ENCODING 'UTF8';
\c airflow_db
GRANT ALL ON SCHEMA public TO airflow_user;
SQL
      ok "airflow_user and airflow_db created"
    fi
    if [ "$(psql_su -c "select 1 from pg_roles where rolname='replicator'")" != 1 ]; then
      psql_su -v pw="$(sudo cat "$REPL_FILE")" <<'SQL'
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD :'pw';
SQL
      ok "replicator created"
    fi
    unset dbpw
    local hba=$PGDATA/pg_hba.conf changed=0 line
    for line in "host replication replicator $VM2_IP/32 scram-sha-256" \
                "host replication replicator $VM1_IP/32 scram-sha-256" \
                "host airflow_db airflow_user 127.0.0.1/32 scram-sha-256"; do
      sudo grep -qxF "$line" "$hba" || { sudo sed -i "1i $line" "$hba"; changed=1; }
    done
    sudo head -4 "$hba"
    psql_su -c "ALTER SYSTEM SET listen_addresses = '*'" -c "ALTER SYSTEM SET wal_keep_size = '512MB'" \
            -c "ALTER SYSTEM SET max_slot_wal_keep_size = '10GB'" >/dev/null
    if [ "$(psql_su -c "select 1 from pg_replication_slots where slot_name='$PG_SLOT'")" != 1 ]; then
      psql_su -c "select pg_create_physical_replication_slot('$PG_SLOT')" >/dev/null; ok "slot $PG_SLOT created"
    fi
    write_pgpass
    # pending_restart is only set once the server has re-read its configuration
    psql_su -c 'select pg_reload_conf()' >/dev/null; sleep 1
    if [ "$(psql_su -c 'select count(*) from pg_settings where pending_restart')" != 0 ]; then
      sudo systemctl restart postgresql; ok "restarted (settings that need a restart changed)"
    elif [ "$changed" = 1 ]; then
      sudo systemctl reload postgresql; ok "reloaded (access rules changed)"
    fi
    PGPASSWORD="$(settings_value AIRFLOW__DATABASE__SQL_ALCHEMY_CONN | sed -n 's|.*://airflow_user:\([^@]*\)@.*|\1|p')" \
      psql -h 127.0.0.1 -U airflow_user -d airflow_db -tAc 'select version()' | head -1
    ok "primary ready (listening on all addresses; firewalld admits 5432 only from $PEER_IP)"
  else
    step "PostgreSQL 16 standby of $VM1_IP"
    sudo test -f "$REPL_FILE" || die "$REPL_FILE missing: run 'sync-secrets' on VM 1 first"
    write_pgpass
    if sudo test -f "$PGDATA/PG_VERSION"; then
      sudo test -f "$PGDATA/standby.signal" || die "$PGDATA holds a primary database: refusing to overwrite it"
      ok "replica already initialised"
    else
      timeout 5 bash -c "</dev/tcp/$VM1_IP/5432" 2>/dev/null || die "tcp/5432 to $VM1_IP blocked: run phase firewall on VM 1"
      (cd /tmp && sudo -u postgres env PGPASSFILE="$PGPASS"          pg_basebackup -h "$VM1_IP" -U replicator -D "$PGDATA" -X stream -S "$PG_SLOT" -c fast -w)
      sudo -u postgres touch "$PGDATA/standby.signal"
      printf "primary_conninfo = 'host=%s port=5432 user=replicator passfile=%s application_name=%s'\nprimary_slot_name = '%s'\n" \
        "$VM1_IP" "$PGPASS" "$MY_HOST" "$PG_SLOT" | sudo -u postgres tee -a "$PGDATA/postgresql.auto.conf" >/dev/null
      sudo restorecon -R "$DATA/pgsql"
      ok "base backup taken"
    fi
    sudo systemctl enable --now postgresql
    sleep 3
    [ "$(psql_su -c 'select pg_is_in_recovery()')" = t ] || die "PostgreSQL is not in recovery (standby) mode"
    ok "standby running: $(psql_su -c "select status||' from '||sender_host from pg_stat_wal_receiver")"
  fi
}

phase_peer_key() {
  [ "$ROLE" = primary ] || die "run peer-key on VM 1 ($VM1_IP)"
  step "One-time key for the copy to VM 2"
  mkdir -p "$HOME/.ssh"; chmod 0700 "$HOME/.ssh"
  [ -f "$PEER_KEY" ] || ssh-keygen -q -t ed25519 -N '' -C "$PEER_TAG" -f "$PEER_KEY"
  echo "    public key (for phase peer-trust on VM 2):"
  cat "$PEER_KEY.pub"
}

phase_peer_trust() {
  [ "$ROLE" = standby ] || die "run peer-trust on VM 2 ($VM2_IP)"
  local key=${2:-} re="^ssh-ed25519 [A-Za-z0-9+/=]+ $PEER_TAG\$"
  [[ "$key" =~ $re ]] || die "usage: peer-trust 'ssh-ed25519 <key> $PEER_TAG'"
  step "Admit the one-time key, from VM 1 ($VM1_IP) only"
  mkdir -p "$HOME/.ssh"; chmod 0700 "$HOME/.ssh"
  touch "$HOME/.ssh/authorized_keys"; chmod 0600 "$HOME/.ssh/authorized_keys"
  sed -i "/ $PEER_TAG\$/d" "$HOME/.ssh/authorized_keys"
  echo "from=\"$VM1_IP\",no-agent-forwarding,no-port-forwarding,no-X11-forwarding,no-pty $key" >> "$HOME/.ssh/authorized_keys"
  ok "admitted; remove it with phase peer-untrust after sync-secrets"
}

phase_peer_untrust() {
  [ "$ROLE" = standby ] || die "run peer-untrust on VM 2 ($VM2_IP)"
  step "Remove the one-time key"
  if [ -f "$HOME/.ssh/authorized_keys" ]; then sed -i "/ $PEER_TAG\$/d" "$HOME/.ssh/authorized_keys"; fi
  if grep -q "$PEER_TAG" "$HOME/.ssh/authorized_keys" 2>/dev/null; then die "key still present"; fi
  ok "no one-time key admitted"
}

phase_sync_secrets() {
  [ "$ROLE" = primary ] || die "run sync-secrets on VM 1 ($VM1_IP)"
  step "Copy settings and replication password to VM 2 ($VM2_IP)"
  sudo test -f "$AF_SYSCONF" && sudo test -f "$REPL_FILE" || die "secrets missing here: run phase postgres first"
  [ -f "$PEER_KEY" ] || die "no one-time key: run peer-key here and peer-trust on VM 2 first"
  local SSH=(ssh -i "$PEER_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)
  "${SSH[@]}" "opc@$VM2_IP" 'id airflow' >/dev/null \
    || die "cannot reach VM 2 as opc with the one-time key, or user airflow missing there (peer-trust; packages on VM 2)"
  sudo tar -C / -cf - etc/sysconfig/airflow root/.edp-prd-replication | "${SSH[@]}" "opc@$VM2_IP" \
    'sudo tar -C / --no-same-owner -xf - && sudo chown root:airflow /etc/sysconfig/airflow && sudo chmod 0640 /etc/sysconfig/airflow && sudo chown root:root /root/.edp-prd-replication && sudo chmod 0600 /root/.edp-prd-replication'
  local here there
  here=$(sudo sha256sum "$AF_SYSCONF" "$REPL_FILE" | awk '{print $1}' | tr '\n' ' ')
  there=$("${SSH[@]}" "opc@$VM2_IP" "sudo sha256sum $AF_SYSCONF $REPL_FILE" | awk '{print $1}' | tr '\n' ' ')
  [ "$here" = "$there" ] || die "checksums differ after the copy"
  ok "both files identical on VM 2 (checksums compared, contents not shown)"
  rm -f "$PEER_KEY" "$PEER_KEY.pub"
  ok "one-time key deleted here; run peer-untrust on VM 2"
}

phase_airflow() {
  step "Folders"
  id airflow >/dev/null 2>&1 || die "user airflow missing: run phase packages first"
  mountpoint -q "$DATA" || die "$DATA not mounted: run phase data first"
  sudo mkdir -p "$AF_HOME"/{dags,plugins,bin} "$AF_LOGS"
  sudo chown airflow:airflow "$AF_HOME" "$AF_HOME"/{dags,plugins,bin} "$DATA/airflow" "$AF_LOGS"

  step "Airflow $AF_VERSION in $AF_VENV"
  if sudo -u airflow "$AF_VENV/bin/airflow" version 2>/dev/null | grep -qx "$AF_VERSION"; then
    ok "already installed"
  else
    (cd /tmp
     sudo -u airflow "$PY" -m venv "$AF_VENV"
     sudo -u airflow "$AF_VENV/bin/pip" install --quiet --upgrade pip
     sudo -u airflow "$AF_VENV/bin/pip" install --quiet \
       "apache-airflow[postgres,fab,oracle,common-sql,standard]==$AF_VERSION" --constraint "$AF_CONSTRAINTS")
  fi
  sudo -u airflow "$AF_VENV/bin/pip" freeze | sudo -u airflow tee "$AF_HOME/requirements-airflow.lock" >/dev/null
  grep -E '^(apache-airflow|apache-airflow-providers-(oracle|fab|postgres|common-sql|standard))==' "$AF_HOME/requirements-airflow.lock"

  step "Wrapper and services"
  sudo install -o airflow -g airflow -m 0750 "$REPO/infra/airflow-run.sh" "$AF_RUN"
  for f in "$REPO"/infra/systemd/airflow-*.service; do
    sudo install -o root -g root -m 0644 "$f" "/etc/systemd/system/$(basename "$f")"
  done
  sudo systemctl daemon-reload
  sudo test -f "$AF_SYSCONF" || die "$AF_SYSCONF missing: on VM 1 run phase postgres; for VM 2 run sync-secrets on VM 1"
  [ "$(settings_value AIRFLOW__API__BASE_URL)" = "https://$GW_HOST/airflow" ] || die "unexpected AIRFLOW__API__BASE_URL"

  if [ "$ROLE" = primary ]; then
    step "Metadata tables, PROD DAGs, start"
    (cd /tmp
     sudo -u airflow "$AF_RUN" db check
     sudo -u airflow "$AF_RUN" db migrate
     sudo -u airflow "$AF_RUN" fab-db migrate)
    install_dags
    # shellcheck disable=SC2086
    sudo systemctl enable --now $AF_SERVICES
    local i; for i in $(seq 1 30); do curl -sf "$AF_HEALTH" >/dev/null && break; sleep 4; done
    curl -s "$AF_HEALTH"; echo
    cat <<EOF
    Next (once, interactively): the first named administrator
      read -rs AFPW; sudo -u airflow $AF_RUN users create -u <username> -f <first> -l <last> -e <email> -r Admin -p "\$AFPW"; unset AFPW
EOF
  else
    step "Standby: PROD DAGs, services installed, not started"
    install_dags
    # shellcheck disable=SC2086
    sudo systemctl disable --now $AF_SERVICES 2>/dev/null || true
    ok "Airflow stays stopped on VM 2 until a failover (never run both against separate databases)"
  fi
}

install_dags() {
  # PROD DAGs live in infra/prod/dags (the SIT dags/ folder is not deployed to PROD)
  local f
  for f in "$HERE"/dags/*.py; do
    # Import test with Airflow's own Python and settings first: a broken file never reaches the DAG folder
    (cd /tmp && sudo -u airflow bash -c "set -a; . '$AF_SYSCONF'; set +a; '$AF_VENV/bin/python' '$f'") \
      || die "DAG $(basename "$f") does not import; not installed"
    sudo install -o airflow -g airflow -m 0644 "$f" "$AF_HOME/dags/$(basename "$f")"
    ok "DAG $(basename "$f")"
  done
}

phase_pylibs() {
  # Packages the DAG code imports inside tasks (oci: direct Data Flow launch). Installed into the running venv only when
  # the Airflow constraints resolve and pip adds packages without upgrading or downgrading an installed one.
  step "Extra packages ($AF_EXTRA_REQ) -> $AF_VENV"
  sudo test -x "$AF_VENV/bin/pip" || die "$AF_VENV missing: run phase airflow first"
  local tmp; tmp=$(sudo -u airflow mktemp -d /tmp/pylibs.XXXXXX)
  sudo install -o airflow -g airflow -m 0644 "$HERE/$AF_EXTRA_REQ" "$tmp/req.txt"
  sed 's/^/    /' "$HERE/$AF_EXTRA_REQ"
  (cd /tmp && sudo -u airflow "$AF_VENV/bin/pip" install --quiet --dry-run --report "$tmp/report.json" \
     -r "$tmp/req.txt" --constraint "$AF_CONSTRAINTS") \
    || { sudo rm -rf "$tmp"; die "pip cannot resolve $AF_EXTRA_REQ with the Airflow constraints; nothing changed"; }
  local changes
  changes=$(cd /tmp && sudo -u airflow "$AF_VENV/bin/python" -I -c '
import json, sys
from importlib.metadata import PackageNotFoundError, version
for item in json.load(open(sys.argv[1]))["install"]:
    name, new = item["metadata"]["name"], item["metadata"]["version"]
    try:
        old = version(name)
    except PackageNotFoundError:
        print("new", name, new, file=sys.stderr); continue
    if old != new: print(f"{name} {old} -> {new}")
' "$tmp/report.json")
  if [ -n "$changes" ]; then sudo rm -rf "$tmp"; die "would change installed packages: $changes; nothing changed"; fi
  (cd /tmp && sudo -u airflow "$AF_VENV/bin/pip" install --quiet -r "$tmp/req.txt" --constraint "$AF_CONSTRAINTS")
  sudo rm -rf "$tmp"
  sudo -u airflow "$AF_VENV/bin/pip" freeze | sudo -u airflow tee "$AF_HOME/requirements-airflow.lock" >/dev/null
  (cd /tmp && sudo -u airflow "$AF_VENV/bin/python" -I -c "import oci; print('    ok    oci', oci.__version__)") \
    || die "oci does not import in $AF_VENV"
  info "running Airflow processes pick the package up in new task processes; no restart needed"
}

phase_dags() {
  step "PROD DAGs -> $AF_HOME/dags"
  sudo test -d "$AF_HOME/dags" || die "$AF_HOME/dags missing: run phase airflow first"
  install_dags
  [ "$ROLE" = standby ] && info "standby: the DAG processor parses them after a failover"
  return 0
}

phase_dbt() {
  step "dbt with PROD settings"
  [ -f "$DBT_SRC/infra/setup_dbt_vm.sh" ] || die "dbt_edp package missing: unpack it to $DBT_SRC"
  getent group dbt >/dev/null || die "group dbt missing: run phase packages first"
  grep -q '^    prd:' "$DBT_SRC/profiles.yml.template" \
    || die "the dbt_edp package has no prd output in profiles.yml.template: package a dbt_edp commit with target prd"
  if ! sudo test -f "$DBT_HOME/.env"; then
    sudo mkdir -p "$DBT_HOME"; sudo chown opc:dbt "$DBT_HOME"; sudo chmod 2770 "$DBT_HOME"
    local tmp; tmp=$(mktemp)
    sed -e 's|EXAMPLEDB_EDPSIT|EXAMPLEDB_EDPPROD|' -e 's|edpsit_low|edpprod_low|g' -e 's|^DBT_TARGET=.*|DBT_TARGET=prd|' \
        -e 's|ADB private endpoint (exampleadb) inside the test network|PROD ADB private endpoint (exampleadb1, 10.0.0.19) inside the production network|' \
        "$DBT_SRC/infra/dbt.env.template" > "$tmp"
    grep -q EDPPROD "$tmp" || { rm -f "$tmp"; die "PROD values not applied to the dbt settings template"; }
    sudo install -o opc -g dbt -m 0640 "$tmp" "$DBT_HOME/.env"; rm -f "$tmp"
    ok "$DBT_HOME/.env written with PROD values (passwords empty)"
  fi
  # dbt target prd (dbt_edp profiles.yml): edp_sit_window filters on target sit only, and the
  # run-start check edp_assert_target needs prd to accept the PROD database. Also for an existing .env.
  sudo grep -qx 'DBT_ORACLE_DATABASE=EXAMPLEDB_EDPPROD' "$DBT_HOME/.env" \
    || die "$DBT_HOME/.env does not point at EXAMPLEDB_EDPPROD"
  if ! sudo grep -qx 'DBT_TARGET=prd' "$DBT_HOME/.env"; then
    # The new file holds the passwords: build it next to .env (0600), never in /tmp.
    local env_new; env_new=$(mktemp "$DBT_HOME/.env.new.XXXXXX")
    sudo cp -p "$DBT_HOME/.env" "$DBT_HOME/.env.bak-$(date +%Y%m%d%H%M)"
    { sudo grep -v '^DBT_TARGET=' "$DBT_HOME/.env"; echo 'DBT_TARGET=prd'; } | sudo tee "$env_new" >/dev/null
    sudo chown opc:dbt "$env_new"; sudo chmod 0640 "$env_new"; sudo mv -f "$env_new" "$DBT_HOME/.env"
    ok "DBT_TARGET=prd set in $DBT_HOME/.env (old file kept as .env.bak-*)"
  fi
  local rc=0
  bash "$DBT_SRC/infra/setup_dbt_vm.sh" || rc=$?
  if [ "$rc" -ne 0 ] && ! sudo test -f "$DBT_HOME/wallet/tnsnames.ora"; then
    cat <<EOF
    Expected stop the first time: the PROD wallet. Download the *instance* wallet of adwedpprod01 (not the
    regional one), bring it to this VM, then
        unzip -o ~/Wallet_edpprod.zip -d $DBT_HOME/wallet && rm ~/Wallet_edpprod.zip
    set DBT_ORACLE_PASSWORD and WALLET_PASSWORD in $DBT_HOME/.env, and run this phase again.
EOF
    exit 1
  fi
  [ "$rc" -eq 0 ] || exit "$rc"
}

phase_tls() {
  local ca_dir=/etc/pki/edp-ca ca_key=/etc/pki/edp-ca/edp-prd-ca-$NN.key ca_crt=/etc/pki/edp-ca/edp-prd-ca-$NN.crt
  local key=/etc/pki/nginx/private/airflow-vm.key crt=/etc/pki/nginx/airflow-vm.crt
  step "Internal CA $NN and the nginx certificate (SAN IP:$MY_IP)"
  sudo mkdir -p "$ca_dir" /etc/pki/nginx/private; sudo chmod 0700 "$ca_dir" /etc/pki/nginx/private
  (cd /tmp
   if ! sudo test -f "$ca_crt"; then
     sudo openssl req -x509 -newkey rsa:3072 -sha256 -days 3650 -nodes -keyout "$ca_key" -out "$ca_crt" \
       -subj "/O=Acme/OU=EDP/CN=EDP PROD Internal CA $NN" \
       -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
     ok "CA created"
   fi
   if ! sudo test -f "$crt"; then
     sudo openssl req -newkey rsa:2048 -nodes -keyout "$key" -out "$ca_dir/airflow-vm.csr" -subj "/O=Acme/OU=EDP/CN=$MY_IP" 2>/dev/null
     printf 'basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:%s,DNS:%s\n' \
       "$MY_IP" "$MY_HOST" | sudo tee "$ca_dir/airflow-vm.ext" >/dev/null
     sudo openssl x509 -req -in "$ca_dir/airflow-vm.csr" -CA "$ca_crt" -CAkey "$ca_key" -CAcreateserial \
       -days 825 -sha256 -extfile "$ca_dir/airflow-vm.ext" -out "$crt" 2>/dev/null
     ok "certificate issued"
   fi)
  sudo chmod 0600 "$ca_key" "$key"
  sudo restorecon -R /etc/pki/nginx "$ca_dir"
  sudo openssl verify -CAfile "$ca_crt" "$crt"
  sudo openssl x509 -in "$crt" -noout -subject -enddate -ext subjectAltName | sed 's/^/    /'
  echo "    Public CA certificate for the gateway CA bundle edp-prd-internal-ca-$NN (public; the key stays here):"
  sudo cat "$ca_crt"
}

phase_nginx() {
  step "nginx site for Airflow"
  sudo test -f /etc/pki/nginx/airflow-vm.crt || die "certificate missing: run phase tls first"
  local tmp; tmp=$(mktemp)
  sed -e "s|@VM_IP@|$MY_IP|g" -e "s|@VM_HOST@|$MY_HOST|g" -e "s|@GW_HOST@|$GW_HOST|g" -e "s|@GW_SUBNET@|$GW_SUBNET|g" \
      "$HERE/nginx/airflow-prd.conf" > "$tmp"
  grep -q '@[A-Z_]*@' "$tmp" && { rm -f "$tmp"; die "unfilled placeholder in the nginx template"; }
  local bak=""
  if sudo test -f /etc/nginx/conf.d/airflow.conf && ! sudo cmp -s "$tmp" /etc/nginx/conf.d/airflow.conf; then
    bak="/etc/nginx/conf.d/airflow.conf.bak-$(date +%Y%m%d%H%M)"
    sudo cp -p /etc/nginx/conf.d/airflow.conf "$bak"
  fi
  sudo install -o root -g root -m 0644 "$tmp" /etc/nginx/conf.d/airflow.conf; rm -f "$tmp"
  [ "$(getenforce)" = Enforcing ] && sudo setsebool -P httpd_can_network_connect 1
  sudo mkdir -p "$DOCS_DIR"; sudo chmod 0755 "$DOCS_DIR"; sudo restorecon -R "$DOCS_DIR"
  if ! sudo nginx -t; then
    # a broken site must not stay on disk: the running nginx keeps the old one, a restart would not start
    if [ -n "$bak" ]; then sudo cp -p "$bak" /etc/nginx/conf.d/airflow.conf; fi
    die "nginx configuration test failed: previous site restored, nginx not reloaded"
  fi
  sudo systemctl enable --now nginx
  sudo systemctl reload nginx
  ok "nginx active"
  # The site no longer uses the shared dbtdocs password (Airflow sign-in instead): remove it once nginx runs
  # without it, so no unused secret stays on the VM
  local f
  for f in $DOCS_RETIRED; do
    if sudo test -e "$f"; then sudo rm -f "$f"; ok "retired $f (shared dbt docs sign-in)"; fi
  done
}

docs_probe() {   # "<HTTP status> <redirect URL>" for a path through this VM's nginx; optional: a _token cookie value
  local args=(-s -o /dev/null -w '%{http_code} %{redirect_url}' -m 20 --cacert "/etc/pki/edp-ca/edp-prd-ca-$NN.crt")
  [ -n "${2:-}" ] && args+=(-H "Cookie: _token=$2")
  sudo curl "${args[@]}" "https://$MY_IP$1" || true
}

docs_checks() {   # phases docs and verify: what nginx answers without a valid Airflow session
  local r
  r=$(docs_probe /dbt-docs/)
  [ "${r%% *}" = 301 ] && [[ "$r" == */airflow/dbt-docs/ ]] && ok "old /dbt-docs/: 301 to /airflow/dbt-docs/" \
    || { echo "    FAIL  old /dbt-docs/: $r (expected 301 to /airflow/dbt-docs/)"; return 1; }
  if [ "$ROLE" != primary ]; then
    info "standby: Airflow is stopped here, so the sign-in checks are skipped"; return 0
  fi
  r=$(docs_probe /airflow/dbt-docs/)
  [ "${r%% *}" = 302 ] && [[ "$r" == *"$DOCS_LOGIN" ]] && ok "/airflow/dbt-docs/ without a session: 302 to the Airflow sign-in" \
    || { echo "    FAIL  /airflow/dbt-docs/ without a session: $r (expected 302 to $DOCS_LOGIN)"; return 1; }
  r=$(docs_probe /airflow/dbt-docs/ not.a.valid-token)
  [ "${r%% *}" = 302 ] && ok "/airflow/dbt-docs/ with an invalid session cookie: 302 to the Airflow sign-in" \
    || { echo "    FAIL  /airflow/dbt-docs/ with an invalid session cookie: $r (expected 302)"; return 1; }
  info "signed in: open https://$GW_HOST/airflow/dbt-docs/ in a browser after signing in to Airflow"
}

phase_docs() {
  step "dbt docs on $MY_HOST: generate (static) and install to $DOCS_DIR"
  [ -x "$DBT_HOME/bin/dbt-run" ] || die "$DBT_HOME/bin/dbt-run missing: run phase dbt first"
  sudo grep -qx 'DBT_TARGET=prd' "$DBT_HOME/.env" || die "$DBT_HOME/.env has no DBT_TARGET=prd: run phase dbt first"
  sudo grep -qx 'DBT_ORACLE_DATABASE=EXAMPLEDB_EDPPROD' "$DBT_HOME/.env" \
    || die "$DBT_HOME/.env does not point at EXAMPLEDB_EDPPROD"
  sudo test -d "$DOCS_DIR" || die "$DOCS_DIR missing: run phase nginx first"
  # Compiles the project and reads the data dictionary; writes nothing to the database. Its own target path, so
  # target/ of the project runs (manifest, run_results.json) stays as it is. dbt-run waits for the build lock.
  mkdir -p -m 2770 "$DOCS_TARGET"   # group dbt (setgid): opc, ocarun and airflow can all refresh it
  "$DBT_HOME/bin/dbt-run" docs generate --static --target-path "$DOCS_TARGET"
  local f=$DOCS_TARGET/static_index.html size
  [ -s "$f" ] || die "$f missing: docs generate did not write the static site"
  size=$(stat -c %s "$f")
  [ "$size" -gt 100000 ] || die "$f has only $size bytes: not installed"
  sudo install -o root -g root -m 0644 "$f" "$DOCS_DIR/index.html"
  sudo restorecon -R "$DOCS_DIR"
  ok "installed $DOCS_DIR/index.html ($size bytes)"
  step "Check through nginx on $MY_IP"
  docs_checks || die "nginx does not guard the dbt docs as expected: run phase nginx"
}

phase_users() {
  [ "$ROLE" = primary ] || die "run users on VM 1: the accounts live in airflow_db, which VM 2 receives as its replica"
  systemctl is-active -q airflow-api || die "Airflow is not running on this VM"
  [ -f "$AF_USERS" ] || die "$AF_USERS missing"
  step "Personal Airflow accounts from infra/prod/airflow_users.csv"
  local have
  have=$(cd /tmp && sudo -u airflow "$AF_RUN" users list -o plain 2>/dev/null | awk '$1 ~ /^[0-9]+$/ {print tolower($2), tolower($3)}')
  [ -n "$have" ] || die "cannot read the Airflow account list"
  local user first last email role out n_new=0 n_kept=0 n_skip=0
  while IFS=, read -r user first last email role; do
    [ -z "$user" ] || [ "${user:0:1}" = "#" ] && continue
    [[ "$user" =~ ^edpops_[a-z]+$ ]] || die "username '$user' does not follow edpops_<name> (lower case)"
    case "$role" in Admin|Op|User|Viewer) ;; *) die "role '$role' of $user: expected Admin, Op, User or Viewer" ;; esac
    [[ "$email" == *@* ]] && [ -n "$first" ] && [ -n "$last" ] || die "line of $user: first name, last name and e-mail are required"
    if awk -v u="${user,,}" '$1 == u {f = 1} END {exit !f}' <<<"$have"; then
      ok "$user exists, left as it is"; n_kept=$((n_kept + 1)); continue
    fi
    if awk -v e="${email,,}" '$2 == e {f = 1} END {exit !f}' <<<"$have"; then
      info "$user skipped: $email already belongs to another account (change that account's e-mail in the UI first)"
      n_skip=$((n_skip + 1)); continue
    fi
    # --use-random-password: a password nobody sees; an admin sets the first one in the UI
    out=$(cd /tmp && sudo -u airflow "$AF_RUN" users create -u "$user" -f "$first" -l "$last" -e "$email" -r "$role" \
            --use-random-password </dev/null 2>&1) || { echo "$out" | grep -v graphviz | tail -3; die "creating $user failed"; }
    ok "$user created ($role)"; n_new=$((n_new + 1))
  done < <(tr -d '\r' < "$AF_USERS")
  step "Result: $n_new created, $n_kept already there, $n_skip skipped"
  (cd /tmp && sudo -u airflow "$AF_RUN" users list -o plain 2>/dev/null) | awk '$2 == "username" || $1 ~ /^[0-9]+$/ {print "    " $2, $NF}'
  cat <<EOF
    Next, by an Airflow admin in the UI (https://$GW_HOST/airflow/): Security > Users > edit the account >
    Reset Password, give it to the person, who changes it under Your Profile on first sign-in.
EOF
}

phase_firewall() {
  step "firewalld"
  [ "$(sudo firewall-cmd --state 2>/dev/null)" = running ] || die "firewalld not running"
  local r
  for r in "rule family=\"ipv4\" source address=\"$GW_SUBNET\" port port=\"443\" protocol=\"tcp\" accept" \
           "rule family=\"ipv4\" source address=\"$PEER_IP/32\" port port=\"5432\" protocol=\"tcp\" accept"; do
    sudo firewall-cmd --permanent --query-rich-rule="$r" >/dev/null 2>&1 || sudo firewall-cmd --permanent --add-rich-rule="$r" >/dev/null
  done
  sudo firewall-cmd --reload >/dev/null
  sudo firewall-cmd --list-services | sed 's/^/    services:   /'
  sudo firewall-cmd --list-rich-rules | sed 's/^/    rich rule:  /'
}

phase_verify() {
  step "Data volume";   df -h "$DATA" | tail -1
  step "Services"
  # shellcheck disable=SC2086
  local u; for u in postgresql nginx $AF_SERVICES; do printf '    %-24s %s
' "$u" "$(systemctl is-active "$u" 2>/dev/null || true)"; done
  step "PostgreSQL"
  if [ "$ROLE" = primary ]; then
    psql_su -c "select 'replica '||client_addr||' '||state||', replay lag '||coalesce(replay_lag::text,'0') from pg_stat_replication" \
      | sed 's/^/    /'
  else
    psql_su -c "select 'in recovery: '||pg_is_in_recovery()||', last replay '||coalesce(pg_last_xact_replay_timestamp()::text,'n/a')" | sed 's/^/    /'
  fi
  step "Airflow"
  if [ "$ROLE" = primary ]; then
    curl -s "$AF_HEALTH" || echo "    no answer on $AF_HEALTH"; echo
    sudo curl -s --cacert "/etc/pki/edp-ca/edp-prd-ca-$NN.crt" "https://$MY_IP/airflow/api/v2/monitor/health"; echo
  else
    info "standby: Airflow services are expected to be inactive"
  fi
  step "dbt docs"
  if sudo test -s "$DOCS_DIR/index.html"; then
    ok "$(sudo stat -c '%s bytes, installed %y' "$DOCS_DIR/index.html")"
  else
    info "no docs installed yet (phase docs)"
  fi
  docs_checks || true
  step "Listening ports"
  sudo ss -ltnp | awk 'NR>1{print $4}' | grep -E ':(22|443|5432|8080)$' | sort -u | sed 's/^/    /' || true
}

case "$PHASE" in
  preflight)    phase_preflight ;;
  data)         phase_data ;;
  packages)     phase_packages ;;
  postgres)     phase_postgres ;;
  peer-key)     phase_peer_key ;;
  peer-trust)   phase_peer_trust "$@" ;;
  peer-untrust) phase_peer_untrust ;;
  sync-secrets) phase_sync_secrets ;;
  airflow)      phase_airflow ;;
  dags)         phase_dags ;;
  pylibs)       phase_pylibs ;;
  dbt)          phase_dbt ;;
  tls)          phase_tls ;;
  nginx)        phase_nginx ;;
  docs)         phase_docs ;;
  users)        phase_users ;;
  firewall)     phase_firewall ;;
  verify)       phase_verify ;;
  *) die "unknown phase '$PHASE'" ;;
esac
echo; echo "done: $PHASE   (log: $LOG)"
