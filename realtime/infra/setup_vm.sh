#!/usr/bin/env bash
# Installs edp-realtime on a PROD Airflow VM. Run as opc (sudo) from the unpacked package
# /opt/edp-setup/edp-realtime.
#
#   bash infra/setup_vm.sh preflight   python3.11, airflow user, package present
#   bash infra/setup_vm.sh install     /opt/realtime: own venv (not Airflow's), the package, config, wrapper rt-run
#   bash infra/setup_vm.sh env         /opt/realtime/.env with the EDPUSER credential. Interactive only (SSH):
#                                      the password is typed on the VM and never passes Run Command or a laptop
#   bash infra/setup_vm.sh check       network to the source, the store's permissions, and (if .env exists)
#                                      a read-only dry run of one small table; writes only under realtime/_probe/
#   bash infra/setup_vm.sh client-probe  read-only: installed Oracle clients and the Instant Client packages the
#                                      enabled repositories offer
#   bash infra/setup_vm.sh client      Oracle Instant Client 19c Basic for thick mode: for a source that thin mode cannot
#                                      log in to. The OL9 repositories
#                                      have no 19c, so the ZIP comes from download.oracle.com, checked against size and
#                                      SHA256 before it is unpacked into /opt/realtime. Needs libaio + libnsl (OL9).
#                                      Writes client.env (no secrets).
#   bash infra/setup_vm.sh all         preflight + install + check
#
# Layout: /opt/realtime/{.venv,config/tables_pilot.yaml,bin/rt-run,.env,client.env,VERSION}, owner airflow.
# Stage 2 adds /opt/realtime/adw.env (EDP_RT_ADW_DSN/_USER/_PASSWORD/_WALLET_DIR/_WALLET_PASSWORD
# [/_FROM_CYCLE], mode 0600) and the LIVE_BASE instance wallet /opt/realtime/adw_wallet; both are written by the
# secret procedure in Cloud Shell (README, section "Stage 2: ADW"), never by this script.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY=python3.11
RT=/opt/realtime
VENV=$RT/.venv
RUN_USER=airflow
STORE="oci://prod@examplens/realtime"
# Read-only standby of the source, as reached from the VMs (placeholder).
SRC_HOST=10.0.0.11
SRC_PORT=1521
DSN="${DSN:-$SRC_HOST:$SRC_PORT/core-standby.acme.example}"
PROBE_TABLE=SRCC.COMPLAINTS          # a small table
# Oracle Instant Client Basic 19.33 (Linux x86-64), size and SHA256 as published on Oracle's download page
IC_VERSION=19.33.0.0.0
IC_URL=https://download.oracle.com/otn_software/linux/instantclient/1933000/instantclient-basic-linux.x64-19.33.0.0.0dbru.zip
IC_BYTES=84596465
IC_SHA256=a2fc1f32b776c1b574c231727d067cca522259c5d8854afdc41caf3ea8f7ef0d
IC_DIR=$RT/instantclient_19_33

step() { printf '\n== %s\n' "$*"; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
as_run() { sudo -u "$RUN_USER" -H "$@"; }

phase_preflight() {
  step "preflight"
  command -v "$PY" >/dev/null || die "$PY missing"
  id "$RUN_USER" >/dev/null 2>&1 || die "user $RUN_USER missing (install Airflow first)"
  [ -f "$HERE/pyproject.toml" ] || die "package not found under $HERE"
  echo "python: $($PY --version)  package: $HERE  $(cat "$HERE/../PACKAGE" 2>/dev/null | grep edp-realtime || true)"
}

phase_install() {
  step "install into $RT"
  sudo mkdir -p "$RT"/{config,bin}
  sudo chown "$RUN_USER:$RUN_USER" "$RT" "$RT"/{config,bin}
  if [ ! -x "$VENV/bin/python" ]; then
    as_run "$PY" -m venv "$VENV"
    as_run "$VENV/bin/pip" install --quiet --upgrade pip
  fi
  # build from a private copy: the package directory is read-only for the run user
  tmp=$(as_run mktemp -d)
  as_run cp -r "$HERE/." "$tmp/src"
  as_run "$VENV/bin/pip" install --quiet --upgrade "$tmp/src[oci]"
  as_run rm -rf "$tmp"
  sudo install -o "$RUN_USER" -g "$RUN_USER" -m 0644 "$HERE/config/tables_pilot.yaml" "$RT/config/tables_pilot.yaml"
  sudo tee "$RT/bin/rt-run" >/dev/null <<EOF
#!/usr/bin/env bash
# rt-run [--dry-run] TABLE...   one cycle per table, then (stage 2) the ADW apply of the committed cycles;
#                               called by the Airflow DAG edp_realtime_pilot
set -uo pipefail
# thick-mode settings (no secrets), written by setup_vm.sh client
if [ -f $RT/client.env ]; then set -a; . $RT/client.env; set +a; fi
args=(); tables=(); dry=0
for a in "\$@"; do
  if [ "\$a" = "--dry-run" ]; then args+=(--dry-run); dry=1; else args+=(--table "\$a"); tables+=(--table "\$a"); fi
done
$VENV/bin/edp-realtime run --config $RT/config/tables_pilot.yaml --store $STORE --env-file $RT/.env "\${args[@]}"
rc=\$?
# stage 2: only once $RT/adw.env (LIVE_BASE login + wallet) exists, never on a dry run. Its own process: thin
# mode for ADW, while the cycle above runs in thick mode for the source.
if [ \$dry -eq 0 ] && [ -f $RT/adw.env ]; then
  $VENV/bin/edp-realtime apply --config $RT/config/tables_pilot.yaml --store $STORE --env-file $RT/adw.env "\${tables[@]}" || rc=1
fi
exit \$rc
EOF
  sudo chown "$RUN_USER:$RUN_USER" "$RT/bin/rt-run" && sudo chmod 0755 "$RT/bin/rt-run"
  (cat "$HERE/../PACKAGE" 2>/dev/null | grep edp-realtime || echo "edp-realtime (no PACKAGE file)") | sudo tee "$RT/VERSION" >/dev/null
  as_run "$VENV/bin/pip" freeze | sudo tee "$RT/requirements.lock" >/dev/null
  echo "installed: $(as_run "$VENV/bin/python" -c 'import edp_realtime; print(edp_realtime.__version__)')  $(cat "$RT/VERSION")"
}

phase_env() {
  step "credential file $RT/.env"
  [ -t 0 ] || die "interactive only: run this phase over SSH, not through Run Command"
  read -r -p "source user [EDPUSER]: " user; user=${user:-EDPUSER}
  read -r -s -p "password for $user (not shown): " pw; echo
  [ -n "$pw" ] || die "empty password"
  umask 077
  printf 'EDP_RT_DSN=%s\nEDP_RT_USER=%s\nEDP_RT_PASSWORD=%s\nEDP_RT_EXPECT_DB=CORE\n' "$DSN" "$user" "$pw" \
    | sudo tee "$RT/.env" >/dev/null
  unset pw
  sudo chown "$RUN_USER:$RUN_USER" "$RT/.env" && sudo chmod 0600 "$RT/.env"
  echo "written (owner $RUN_USER, mode 0600); DSN $DSN"
}

phase_check() {
  local rc=0
  step "network: $SRC_HOST:$SRC_PORT"
  [[ $SRC_HOST =~ ^[0-9.]+$ ]] || getent hosts "$SRC_HOST" || { echo "DNS: $SRC_HOST does not resolve"; rc=1; }
  if timeout 5 bash -c "</dev/tcp/$SRC_HOST/$SRC_PORT" 2>/dev/null; then echo "TCP OK"; else echo "TCP FAILED"; rc=1; fi

  step "store: $STORE (write/read/list/delete under _probe/)"
  as_run "$VENV/bin/edp-realtime" probe-store --store "$STORE" || rc=1

  if sudo test -f "$RT/.env"; then
    step "source: read-only dry run of $PROBE_TABLE (Phase A only, nothing written)"
    as_run "$RT/bin/rt-run" --dry-run "$PROBE_TABLE" || rc=1
  else
    step "source: skipped, $RT/.env missing (run phase env over SSH)"
  fi
  [ $rc -eq 0 ] && echo "CHECK OK" || echo "CHECK FAILED"
  return $rc
}

phase_client_probe() {
  step "installed Oracle clients"
  ls -d /usr/lib/oracle/*/client64/lib 2>/dev/null || echo "none under /usr/lib/oracle"
  rpm -qa 'oracle-instantclient*' | sort || true
  step "enabled repositories"
  sudo dnf -q repolist --enabled 2>&1 | sed -n '1,40p'
  step "available Instant Client packages"
  sudo dnf -q list --available 'oracle-instantclient*' 2>&1 | sed -n '1,60p' || true
}

phase_client() {
  step "libaio, libnsl (OL9 repository; the 19c client needs both, OL9 no longer installs libnsl by default)"
  for pkg in libaio libnsl; do
    rpm -q "$pkg" >/dev/null 2>&1 || sudo dnf -y -q install "$pkg"
    rpm -q "$pkg"
  done

  step "Oracle Instant Client Basic $IC_VERSION -> $IC_DIR"
  if [ ! -e "$IC_DIR/libclntsh.so" ]; then
    local tmp zip
    tmp=$(mktemp -d); zip="$tmp/ic.zip"
    curl -fsS --max-time 600 -o "$zip" "$IC_URL"
    [ "$(stat -c %s "$zip")" = "$IC_BYTES" ] || { rm -rf "$tmp"; die "size mismatch: $(stat -c %s "$zip") != $IC_BYTES"; }
    echo "$IC_SHA256  $zip" | sha256sum -c --quiet - || { rm -rf "$tmp"; die "SHA256 mismatch, not unpacked"; }
    echo "size and SHA256 OK"
    # unzip with Python (no extra package); keeps the library symlinks
    "$PY" - "$zip" "$tmp/x" <<'PYEOF'
import os, stat, sys, zipfile
src, dst = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(src) as z:
    for m in z.infolist():
        target = os.path.join(dst, m.filename)
        if not os.path.realpath(target).startswith(os.path.realpath(dst) + os.sep):
            sys.exit(f"unsafe path in zip: {m.filename}")
        mode = m.external_attr >> 16
        if stat.S_ISLNK(mode):
            os.makedirs(os.path.dirname(target), exist_ok=True)
            os.symlink(z.read(m).decode(), target)
        elif m.is_dir():
            os.makedirs(target, exist_ok=True)
        else:
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with open(target, "wb") as f:
                f.write(z.read(m))
            os.chmod(target, (mode & 0o777) or 0o644)
PYEOF
    [ -d "$tmp/x/instantclient_19_33" ] || { rm -rf "$tmp"; die "unexpected ZIP layout"; }
    sudo mv "$tmp/x/instantclient_19_33" "$IC_DIR"
    sudo chown -R root:root "$IC_DIR" && sudo chmod -R u+rwX,go+rX,go-w "$IC_DIR"
    rm -rf "$tmp"
  fi
  [ -e "$IC_DIR/libclntsh.so" ] || die "libclntsh.so missing in $IC_DIR"
  ls -l "$IC_DIR/libclntsh.so"

  step "client.env (thick mode for rt-run)"
  # on Linux the client library must be on the library path when the process starts
  printf 'EDP_RT_ORACLE_CLIENT_LIB=%s\nLD_LIBRARY_PATH=%s\n' "$IC_DIR" "$IC_DIR" | sudo tee "$RT/client.env" >/dev/null
  sudo chown "$RUN_USER:$RUN_USER" "$RT/client.env" && sudo chmod 0644 "$RT/client.env"
  cat "$RT/client.env"
  as_run env LD_LIBRARY_PATH="$IC_DIR" "$VENV/bin/python" -c "import oracledb; oracledb.init_oracle_client(lib_dir='$IC_DIR'); print('thick mode OK, client', '.'.join(map(str, oracledb.clientversion())))"
}

case "${1:-}" in
  preflight) phase_preflight ;;
  install)   phase_install ;;
  env)       phase_env ;;
  check)     phase_check ;;
  client-probe) phase_client_probe ;;
  client)    phase_client ;;
  all)       phase_preflight; phase_install; phase_check ;;
  *) sed -n '2,18p' "$0"; exit 2 ;;
esac
