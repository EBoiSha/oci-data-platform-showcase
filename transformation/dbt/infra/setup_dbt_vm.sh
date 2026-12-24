#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Provision the dbt runner VM (edp-vm-sit, Oracle Linux 9).
#
#   Run as opc, from a copy of the whole dbt_edp folder:
#       bash ~/dbt_edp/infra/setup_dbt_vm.sh
#   It installs the project it sits in to /opt/dbt/dbt_edp; to deploy changes,
#   copy the updated folder and run it again. With REPO_URL set it git-clones
#   instead.
#   Re-runnable: each step checks before it changes anything, and the script
#   stops at the first thing it cannot do itself (missing repo, wallet,
#   network path) with the instruction to fix it.
#
# Everything lives under /opt: SELinux labels /home user_home_t and systemd
# refuses to execute from there, which matters once dbt runs on a timer.
# ---------------------------------------------------------------------------
set -euo pipefail

DBT_HOME="${DBT_HOME:-/opt/dbt}"
REPO_DIR="$DBT_HOME/dbt_edp"
REPO_URL="${REPO_URL:-}"
SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_GROUP=dbt
PY=python3.11

echo "==> 1. System packages"
sudo dnf install -y "$PY" "$PY-pip" git

echo "==> 2. $DBT_HOME, shared by opc (SSH) and ocarun (Run Command) via group $RUN_GROUP"
getent group "$RUN_GROUP" >/dev/null || sudo groupadd "$RUN_GROUP"
for u in opc ocarun; do
  if id "$u" >/dev/null 2>&1; then
    sudo usermod -aG "$RUN_GROUP" "$u"
  else
    echo "    $u does not exist yet; re-run once the Run Command plugin has created it"
  fi
done
sudo mkdir -p "$DBT_HOME"/{bin,logs,wallet}
sudo chown opc:"$RUN_GROUP" "$DBT_HOME" "$DBT_HOME"/{bin,logs,wallet}
sudo chmod 2770 "$DBT_HOME" "$DBT_HOME/logs"
sudo chmod 2750 "$DBT_HOME/bin" "$DBT_HOME/wallet"

echo "==> 3. Project code at $REPO_DIR"
if [ -n "$REPO_URL" ] && [ ! -d "$REPO_DIR/.git" ]; then
  git clone "$REPO_URL" "$REPO_DIR"
elif ! [ "$SRC_DIR" -ef "$REPO_DIR" ] && [ -f "$SRC_DIR/dbt_project.yml" ]; then
  # Allowlist of project items, plus secret patterns excluded inside them: a
  # key or wallet dropped into the folder must never land in group-readable /opt.
  echo "    copying project files from $SRC_DIR"
  items=()
  for i in dbt_project.yml vars.yml selectors.yml requirements.txt requirements.lock profiles.yml.template \
           models macros seeds tests snapshots infra; do
    if [ -e "$SRC_DIR/$i" ]; then items+=("$i"); fi
  done
  excludes=()
  for p in '*.key' '*.pem' '*.ppk' '*.p12' '*.pfx' '*.sso' '*.jks' '*.zip' \
           '*.env' 'cwallet*' 'ewallet*' 'wallet' 'profiles.yml'; do
    excludes+=("--exclude=$p")
  done
  mkdir -p "$REPO_DIR"
  # Replace the code folders wholesale: files deleted or moved in the project
  # (e.g. an old sources YAML) must not linger and redefine sources.
  for d in models macros seeds tests snapshots; do
    if [ -d "$SRC_DIR/$d" ]; then rm -rf "${REPO_DIR:?}/$d"; fi
  done
  tar -C "$SRC_DIR" "${excludes[@]}" -cf - "${items[@]}" | tar -C "$REPO_DIR" -xf -
  secrets=$(cd "$SRC_DIR" && find . -path ./.git -prune -o -type f \( -name '*.key' -o -name '*.pem' \
            -o -name '*.ppk' -o -name '*.p12' -o -name '*.pfx' -o -name 'cwallet*' -o -name 'ewallet*' \) -print)
  if [ -n "$secrets" ]; then
    echo "    WARNING: key/wallet files found in $SRC_DIR. Not copied, but remove them from this VM:"
    echo "$secrets" | sed "s|^\./|        rm $SRC_DIR/|"
  fi
elif [ ! -f "$REPO_DIR/dbt_project.yml" ]; then
  cat <<EOF
    No dbt project found next to this script or at $REPO_DIR.
    Copy the whole dbt_edp folder, keeping its subfolders, and run the script
    from inside it:   bash ~/dbt_edp/infra/setup_dbt_vm.sh
    or clone it:      REPO_URL=<OCI DevOps HTTPS clone URL> bash $0
EOF
  exit 1
fi
if [ -d "$REPO_DIR/.git" ]; then
  git -C "$REPO_DIR" config core.sharedRepository group
fi
sudo chgrp -R "$RUN_GROUP" "$REPO_DIR"
chmod -R g+rwX "$REPO_DIR"
find "$REPO_DIR" -type d -exec chmod g+s {} +

echo "==> 4. Python venv with dbt-core + dbt-oracle (exact set from requirements.lock)"
[ -x "$DBT_HOME/.venv/bin/python" ] || "$PY" -m venv "$DBT_HOME/.venv"
# requirements.txt names the exact dbt versions; requirements.lock pins every dependency (constraints), so
# SIT and PROD install the identical set. Upgrade = change both files in one PR, SIT first, then PROD.
if ! "$DBT_HOME/.venv/bin/pip" install --quiet --upgrade pip \
   || ! "$DBT_HOME/.venv/bin/pip" install --quiet -r "$REPO_DIR/requirements.txt" -c "$REPO_DIR/requirements.lock"; then
  echo "    pip failed. Check egress first:  curl -sI https://pypi.org/simple/dbt-oracle/"
  echo "    No egress -> build a wheelhouse elsewhere (pip download -r requirements.txt -c requirements.lock -d wheels),"
  echo "    move it via Object Storage, then: pip install --no-index -f wheels -r requirements.txt -c requirements.lock"
  exit 1
fi
# The installed set goes next to the venv, not into the repository (keeps the working copy clean), and must
# equal requirements.lock: a left-over or extra package means the venv is not the released one.
"$DBT_HOME/.venv/bin/pip" freeze | sort > "$DBT_HOME/requirements.installed"
if ! diff <(grep -v '^\s*$' "$REPO_DIR/requirements.lock" | sort) "$DBT_HOME/requirements.installed" >/dev/null; then
  echo "    the venv differs from requirements.lock (< lock, > installed):"
  diff <(grep -v '^\s*$' "$REPO_DIR/requirements.lock" | sort) "$DBT_HOME/requirements.installed" | sed 's/^/      /' || true
  echo "    Rebuild the venv:  rm -rf $DBT_HOME/.venv  and run this script again."
  exit 1
fi
echo "    venv = requirements.lock ($(grep -c . "$DBT_HOME/requirements.installed") packages)"
sudo chgrp -R "$RUN_GROUP" "$DBT_HOME/.venv"
chmod -R g+rX "$DBT_HOME/.venv"

echo "==> 5. Runtime config"
if [ ! -f "$DBT_HOME/.env" ]; then
  sudo install -o opc -g "$RUN_GROUP" -m 0640 "$REPO_DIR/infra/dbt.env.template" "$DBT_HOME/.env"
  echo "    created $DBT_HOME/.env -> set DBT_ORACLE_PASSWORD and WALLET_PASSWORD before 'dbt-run debug'"
fi
# profiles.yml holds no secrets, so it always follows the template; a changed one is kept aside in
# $DBT_HOME/backup, outside the working copy: a file left inside it makes vm-git refuse every update.
if ! cmp -s "$REPO_DIR/profiles.yml.template" "$REPO_DIR/profiles.yml"; then
  if [ -f "$REPO_DIR/profiles.yml" ]; then
    mkdir -p "$DBT_HOME/backup"
    cp -p "$REPO_DIR/profiles.yml" "$DBT_HOME/backup/profiles.yml.bak-$(date +%Y%m%d%H%M)"
    echo "    profiles.yml replaced by the template (old one kept as $DBT_HOME/backup/profiles.yml.bak-*)"
  fi
  cp "$REPO_DIR/profiles.yml.template" "$REPO_DIR/profiles.yml"
fi
grep -q '^DBT_TARGET=' "$DBT_HOME/.env" \
  || echo "    $DBT_HOME/.env has no DBT_TARGET: target sit is used (set DBT_TARGET=prd on a PROD VM)"
sudo install -o opc -g "$RUN_GROUP" -m 0750 "$REPO_DIR/infra/dbt-run.sh" "$DBT_HOME/bin/dbt-run"

echo "==> 6. Wallet"
set -a; . "$DBT_HOME/.env"; set +a
TNS="$DBT_HOME/wallet/tnsnames.ora"
if [ ! -f "$TNS" ]; then
  cat <<EOF
    $TNS is missing. Download the EDPSIT *instance* wallet (not the regional
    one, which also opens PROD), copy it over the bastion, then:
        unzip -o ~/Wallet_edpsit.zip -d $DBT_HOME/wallet && rm ~/Wallet_edpsit.zip
        bash $0
EOF
  exit 1
fi
sudo chown -R opc:"$RUN_GROUP" "$DBT_HOME/wallet"
chmod 0640 "$DBT_HOME"/wallet/*
DB_HOST=$(grep -i "^${DBT_ORACLE_TNS_NAME}[[:space:]]*=" "$TNS" | grep -oiP 'host=\K[^)]+' | head -1 || true)
if [ -z "$DB_HOST" ]; then
  echo "    alias $DBT_ORACLE_TNS_NAME not found in $TNS"
  exit 1
fi
echo "    $DBT_ORACLE_TNS_NAME -> $DB_HOST"

echo "==> 7. Network path to the ADB private endpoint"
if ! getent hosts "$DB_HOST"; then
  echo "    $DB_HOST does not resolve. The VCN resolver should answer for the ADB private endpoint."
  exit 1
fi
if timeout 5 bash -c "</dev/tcp/$DB_HOST/1522" 2>/dev/null; then
  echo "    tcp/1522 open"
else
  echo "    tcp/1522 to $DB_HOST blocked: check the NSG on the ADB private endpoint"
  exit 1
fi

echo "==> 8. dbt"
"$DBT_HOME/.venv/bin/dbt" --version

cat <<EOF

--------------------------------------------------------------------------
Done. Next, as opc:
  vi $DBT_HOME/.env                       # DBT_ORACLE_PASSWORD, WALLET_PASSWORD
  $DBT_HOME/bin/dbt-run debug             # wallet, TNS alias, credentials
  $DBT_HOME/bin/dbt-run parse             # project compiles with this dbt version
--------------------------------------------------------------------------
EOF
