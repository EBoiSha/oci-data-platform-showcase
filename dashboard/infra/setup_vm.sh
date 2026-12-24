#!/usr/bin/env bash
# Installs the EDP status page on a PROD dbt/Airflow VM. Run as opc (sudo) from the unpacked package
# /opt/edp-setup/edp-status-dashboard.
#
#   bash infra/setup_vm.sh preflight  python3.11, nginx, the VM certificate, port 8443 free, firewalld, SELinux port
#   bash infra/setup_vm.sh install    user edpmon, /opt/edpmon (own venv, app, edpmon-check), systemd units, web dir.
#                                     Needs no secret; the timer stays off
#   bash infra/setup_vm.sh nginx      /etc/nginx/conf.d/edp-status.conf (own server on 8443) + sign-in user edpstatus
#                                     (password generated here into /root/.edp-prd-edp-status, nginx keeps the hash);
#                                     nginx -t, then a graceful reload (Airflow and dbt docs stay up). A failed test
#                                     removes the new file again and stops
#   bash infra/setup_vm.sh firewall   firewalld: TCP 8443 from the gateway subnet only
#   bash infra/setup_vm.sh enable     timer on + one render now. Active VM (VM 2) only; on VM 1 (cold copy) only with
#                                     FORCE=1 (failover, see the runbook)
#   bash infra/setup_vm.sh disable    timer off (the page stays as last rendered)
#   bash infra/setup_vm.sh render     one render now (systemd service), then its log
#   bash infra/setup_vm.sh verify     local checks: 401 without sign-in, 200 with it, page age, timer, nginx -t
#   bash infra/setup_vm.sh status     timer, last render, page age, DB check (edpmon-check, read-only)
#   bash infra/setup_vm.sh remove     timer, units, nginx file, sign-in, firewall rule, web dir, app + venv.
#                                     /opt/edpmon/.env and wallet stay unless PURGE=1
#   bash infra/setup_vm.sh all        preflight + install + nginx + firewall (not enable)
#
# Layout: /opt/edpmon/{.venv,app,bin/edpmon-check,VERSION} (root, read-only for edpmon),
#         /opt/edpmon/.env + /opt/edpmon/wallet (0600 / 0700, owner edpmon; written by adw/edpmon_ro_cloudshell.sh,
#         never by this script), /usr/share/nginx/edp-status/index.html (owner edpmon, read by nginx).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY=python3.11
APP=/opt/edpmon
VENV=$APP/.venv
RUN_USER=edpmon
WWW=/usr/share/nginx/edp-status
PORT=8443
GW_SUBNET=10.0.1.0/27                  # API Gateway edp-gateway-prd
ACTIVE_IP=10.0.0.15                    # VM 2 renders; VM 1 (10.0.0.14) is the cold copy
CERT=/etc/pki/nginx/airflow-vm.crt        # owned by airflow_edp (phase tls), read-only here
KEY=/etc/pki/nginx/private/airflow-vm.key
NGINX_CONF=/etc/nginx/conf.d/edp-status.conf
HTPASSWD=/etc/nginx/edp-status.htpasswd
PWFILE=/root/.edp-prd-edp-status
WEB_USER=edpstatus
UNITS="edpmon-render.service edpmon-render.timer"
FW_RULE="rule family=\"ipv4\" source address=\"$GW_SUBNET\" port port=\"$PORT\" protocol=\"tcp\" accept"

step() { printf '\n== %s\n' "$*"; }
ok()   { printf '    OK    %s\n' "$*"; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
my_ip() { ip -4 -o addr show scope global | awk '{print $4}' | cut -d/ -f1 | head -1; }

phase_preflight() {
  step "preflight on $(hostname) $(my_ip)"
  command -v "$PY" >/dev/null || die "$PY missing"
  command -v nginx >/dev/null || die "nginx missing (airflow_edp phase packages)"
  sudo test -f "$CERT" && sudo test -f "$KEY" || die "VM certificate missing ($CERT; airflow_edp phase tls)"
  [ -f "$HERE/app/edpmon_render.py" ] || die "package not found under $HERE"
  if sudo ss -ltnH "sport = :$PORT" | grep -q .; then
    sudo grep -qs "listen $PORT" "$NGINX_CONF" || die "port $PORT already in use by something else"
  fi
  [ "$(sudo firewall-cmd --state 2>/dev/null)" = running ] || die "firewalld not running"
  sudo semanage port -l | awk '$1 == "http_port_t"' | grep -qw "$PORT" || die "SELinux: $PORT is not an http_port_t"
  ok "python $($PY --version 2>&1 | cut -d' ' -f2), nginx $(nginx -v 2>&1 | cut -d/ -f2), cert present, port $PORT usable"
  ok "package $(cat "$HERE/../PACKAGE" 2>/dev/null | grep edp-status-dashboard || echo "$HERE")"
}

phase_install() {
  step "install into $APP"
  id "$RUN_USER" >/dev/null 2>&1 || sudo useradd --system --no-create-home --home-dir "$APP" --shell /sbin/nologin "$RUN_USER"
  sudo install -d -o root -g root -m 0755 "$APP" "$APP/app" "$APP/app/templates" "$APP/bin"
  if [ ! -x "$VENV/bin/python" ]; then
    sudo "$PY" -m venv "$VENV"
    sudo "$VENV/bin/pip" install --quiet --upgrade pip
  fi
  sudo "$VENV/bin/pip" install --quiet --no-deps -r "$HERE/requirements.lock"
  sudo "$VENV/bin/pip" check >/dev/null || die "pip check failed"
  sudo install -o root -g root -m 0644 "$HERE/app/edpmon_render.py" "$HERE/app/edpmon_db.py" "$APP/app/"
  sudo install -o root -g root -m 0644 "$HERE/app/templates/index.html.j2" "$HERE/app/templates/batchrunner.html.j2" "$APP/app/templates/"
  sudo tee "$APP/bin/edpmon-check" >/dev/null <<EOF
#!/usr/bin/env bash
# edpmon-check: read-only login + read test as EDPMON_RO with /opt/edpmon/.env (prints counts, never a secret)
set -euo pipefail
[ -f $APP/.env ] || { echo "no $APP/.env yet (adw/edpmon_ro_cloudshell.sh)"; exit 2; }
exec sudo -u $RUN_USER bash -c 'set -a; . $APP/.env; set +a; cd $APP/app; PYTHONDONTWRITEBYTECODE=1 $VENV/bin/python -c "
import edpmon_db
d = edpmon_db.load()
print(\"EDPMON_RO read OK:\", len(d[\"nights\"]), \"nights,\", len(d[\"dwhm\"][\"jobruns\"]), \"DWHM job runs, last capture\", d[\"meta\"][\"loads_captured_at\"])
"'
EOF
  sudo chmod 0755 "$APP/bin/edpmon-check"
  ver=$(cat "$HERE/../PACKAGE" 2>/dev/null | grep edp-status-dashboard || echo "edp-status-dashboard (unpackaged)")
  echo "$ver installed $(date -u +%FT%TZ)" | sudo tee "$APP/VERSION" >/dev/null
  sudo install -d -o "$RUN_USER" -g "$RUN_USER" -m 0755 "$WWW"
  for u in $UNITS; do sudo install -o root -g root -m 0644 "$HERE/infra/systemd/$u" "/etc/systemd/system/$u"; done
  sudo systemctl daemon-reload
  sudo restorecon -R "$APP" "$WWW" /etc/systemd/system/edpmon-render.* >/dev/null 2>&1 || true
  ok "$(cat "$APP/VERSION")"
  ok "timer: $(systemctl is-enabled edpmon-render.timer 2>/dev/null || true) (enable is a separate phase)"
  [ -f "$APP/.env" ] && ok ".env present" || echo "    NOTE  no $APP/.env yet: run adw/edpmon_ro_cloudshell.sh (step S5)"
}

phase_nginx() {
  step "nginx: $NGINX_CONF (port $PORT) + sign-in $WEB_USER"
  ip=$(my_ip)
  tmp=$(mktemp)
  sed -e "s#@VM_IP@#$ip#g" -e "s#@GW_SUBNET@#$GW_SUBNET#g" -e "s#@PORT@#$PORT#g" "$HERE/infra/nginx/edp-status.conf" > "$tmp"
  if ! sudo test -f "$PWFILE"; then
    sudo bash -c "umask 077; openssl rand -base64 32 | tr -dc 'A-Za-z0-9' | cut -c1-24 > '$PWFILE'"
    ok "password generated into $PWFILE (root only, never printed)"
  fi
  hash=$(sudo cat "$PWFILE" | openssl passwd -apr1 -stdin)
  printf '%s:%s\n' "$WEB_USER" "$hash" | sudo tee "$HTPASSWD.new" >/dev/null
  sudo chown root:nginx "$HTPASSWD.new"; sudo chmod 0640 "$HTPASSWD.new"; sudo mv -f "$HTPASSWD.new" "$HTPASSWD"
  had=0; sudo test -f "$NGINX_CONF" && had=1 && sudo cp -p "$NGINX_CONF" "$NGINX_CONF.bak-$(date +%Y%m%d%H%M)"
  sudo install -o root -g root -m 0644 "$tmp" "$NGINX_CONF"; rm -f "$tmp"
  sudo restorecon "$NGINX_CONF" "$HTPASSWD" >/dev/null 2>&1 || true
  if ! sudo nginx -t >/dev/null 2>&1; then
    sudo nginx -t || true
    if [ $had = 1 ]; then sudo cp -p "$(ls -t "$NGINX_CONF".bak-* | head -1)" "$NGINX_CONF"; else sudo rm -f "$NGINX_CONF"; fi
    die "nginx -t failed: the new file was taken back, nginx was not reloaded"
  fi
  sudo systemctl reload nginx
  ok "nginx -t passed, reloaded (graceful); listening: $(sudo ss -ltnH "sport = :$PORT" | wc -l) socket(s) on $PORT"
}

phase_firewall() {
  step "firewalld: TCP $PORT from $GW_SUBNET"
  [ "$(sudo firewall-cmd --state 2>/dev/null)" = running ] || die "firewalld not running"
  sudo firewall-cmd --permanent --query-rich-rule="$FW_RULE" >/dev/null 2>&1 || sudo firewall-cmd --permanent --add-rich-rule="$FW_RULE" >/dev/null
  sudo firewall-cmd --reload >/dev/null
  sudo firewall-cmd --list-rich-rules | grep -F "port=\"$PORT\"" | sed 's/^/    rich rule:  /'
}

phase_enable() {
  step "enable the render timer"
  [ -f "$APP/.env" ] || die "no $APP/.env yet: run adw/edpmon_ro_cloudshell.sh first (step S5)"
  if [ "$(my_ip)" != "$ACTIVE_IP" ] && [ "${FORCE:-0}" != 1 ]; then
    die "$(my_ip) is the cold copy (active: $ACTIVE_IP). For a failover: FORCE=1 bash infra/setup_vm.sh enable"
  fi
  sudo systemctl enable --now edpmon-render.timer
  phase_render
  ok "next: $(systemctl list-timers edpmon-render.timer --no-legend | awk '{print $1, $2, $3}')"
}

phase_disable() {
  step "disable the render timer"
  sudo systemctl disable --now edpmon-render.timer
  ok "timer: $(systemctl is-enabled edpmon-render.timer 2>/dev/null || true)"
}

phase_render() {
  step "render now"
  sudo systemctl start edpmon-render.service || { sudo journalctl -u edpmon-render.service -n 20 --no-pager; die "render failed"; }
  sudo journalctl -u edpmon-render.service -n 3 --no-pager -o cat | sed 's/^/    /'
  ok "page: $(stat -c '%s bytes, %y' "$WWW/index.html" 2>/dev/null || echo missing)"
}

phase_verify() {
  step "verify (local)"
  sudo nginx -t >/dev/null 2>&1 && ok "nginx -t" || die "nginx -t failed"
  url="https://127.0.0.1:$PORT/edp-status/"
  code=$(curl -sk -o /dev/null -w '%{http_code}' "$url")
  [ "$code" = 401 ] && ok "no sign-in: 401" || die "no sign-in: expected 401, got $code"
  code=$(sudo cat "$PWFILE" | awk -v u="$WEB_USER" '{printf "user = \"%s:%s\"\n", u, $0}' | curl -sk -K - -o /dev/null -w '%{http_code}' "$url")
  [ "$code" = 200 ] && ok "signed in: 200" || echo "    WARN  signed in: $code (200 once a page is rendered)"
  if [ -f "$WWW/index.html" ]; then
    age=$(( ($(date +%s) - $(stat -c %Y "$WWW/index.html")) / 60 ))
    [ $age -le 20 ] && ok "page age $age min" || echo "    WARN  page age $age min"
  fi
  ok "timer: $(systemctl is-enabled edpmon-render.timer 2>/dev/null || true), last render: $(systemctl show edpmon-render.service -p Result --value)"
  code=$(curl -sk -o /dev/null -w '%{http_code}' https://127.0.0.1/airflow/api/v2/monitor/health || true)
  ok "Airflow on 443 untouched: /airflow/ health $code"
}

phase_status() {
  step "status"
  systemctl list-timers edpmon-render.timer --no-legend --all | sed 's/^/    timer: /'
  sudo journalctl -u edpmon-render.service -n 5 --no-pager -o short-iso | sed 's/^/    /'
  [ -f "$WWW/index.html" ] && ok "page: $(stat -c '%s bytes, %y' "$WWW/index.html")" || echo "    page: none"
  [ -x "$APP/bin/edpmon-check" ] && sudo "$APP/bin/edpmon-check" | sed 's/^/    /' || true
}

phase_remove() {
  step "remove"
  sudo systemctl disable --now edpmon-render.timer >/dev/null 2>&1 || true
  for u in $UNITS; do sudo rm -f "/etc/systemd/system/$u"; done
  sudo systemctl daemon-reload
  if sudo test -f "$NGINX_CONF"; then sudo rm -f "$NGINX_CONF"; sudo nginx -t >/dev/null 2>&1 && sudo systemctl reload nginx; fi
  sudo rm -f "$HTPASSWD"
  sudo firewall-cmd --permanent --remove-rich-rule="$FW_RULE" >/dev/null 2>&1 || true
  sudo firewall-cmd --reload >/dev/null 2>&1 || true
  sudo rm -rf "$WWW" "$VENV" "$APP/app" "$APP/bin" "$APP/VERSION"
  if [ "${PURGE:-0}" = 1 ]; then
    sudo rm -rf "$APP" "$PWFILE"; id "$RUN_USER" >/dev/null 2>&1 && sudo userdel "$RUN_USER"
    ok "purged: $APP (incl. .env and wallet), $PWFILE, user $RUN_USER"
  else
    ok "kept: $APP/.env, $APP/wallet, $PWFILE, user $RUN_USER (PURGE=1 removes them)"
  fi
}

case "${1:-}" in
  preflight) phase_preflight ;;
  install)   phase_install ;;
  nginx)     phase_nginx ;;
  firewall)  phase_firewall ;;
  enable)    phase_enable ;;
  disable)   phase_disable ;;
  render)    phase_render ;;
  verify)    phase_verify ;;
  status)    phase_status ;;
  remove)    phase_remove ;;
  all)       phase_preflight; phase_install; phase_nginx; phase_firewall ;;
  *) sed -n '2,24p' "$0"; exit 1 ;;
esac
