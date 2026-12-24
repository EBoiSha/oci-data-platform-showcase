#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Git working copies of dbt_edp and airflow_edp on the dbt / Airflow VM.
#
# After the switch the VM runs commits of the OCI DevOps repositories and nothing else:
#   /opt/dbt/dbt_edp     clone of dbt_edp      (the project folder dbt-run works in)
#   /opt/airflow/repo    clone of airflow_edp  (Airflow reads its DAGs from repo/dags)
#
# Run as opc. The first time, in this order:
#   bash vm_git.sh check                                read-only pre-flight
#   bash vm_git.sh clone <dbt branch> <airflow branch>  clone into staging folders and compare them
#                                                       with what runs now; nothing live changes
#   bash vm_git.sh switch [--accept-diff]               staging -> live; the old folders are kept
#   bash vm_git.sh rollback <stamp>                     back to the folders kept by that switch
# Afterwards (switch and update airflow install the command vm-git, which runs this script
# from the working copy):
#   vm-git status                                       branch, commit, local edits per repository
#   vm-git update dbt|airflow                           fetch and check out the head of main
#   vm-git test dbt <selection> [dbt build options]     dbt build of a selection, with a summary
#   vm-git test dags                                    every DAG listed, no import errors
#   vm-git test dag <dag_id>                            trigger one run of an unpaused DAG, follow it
#
# Feature branches (Feature Branch workflow): the working copies above and the scheduled DAGs
# stay on main; each branch gets checkouts of its own, beside them:
#   vm-git branch <branch>                              create or update the branch's checkouts:
#                                                       /opt/dbt/branches/<b>, /opt/airflow/branches/<b>
#   vm-git test branch <branch> <selection> [options]   dbt build from the branch's dbt checkout
#   vm-git branches                                     the branch checkouts, and whether merged
#   vm-git branch-remove <branch>                       after the merge: remove its checkouts
#   bash vm_git.sh setup-branches                       once per VM (EDP team): folders + DAG bundle
# <b> is the branch name with "/" as "-" (feature/x -> feature-x). A branch DAG gets the DAG id
# <dag_id>__<b>, no schedule, and the branch's dbt checkout (the branch block in the DAG file).
#
# Testing a branch: vm-git branch <branch>, then test branch / test dag <dag_id>__<b>; after the
# pull request is merged: update dbt|airflow, then branch-remove <branch>.
# update ... <branch> --shared puts a shared working copy itself on a branch (EDP team only, for
# changes that cannot be tested in a checkout, such as the services; the schedules then run it).
#
# Credential: HTTPS with your own OCI auth token. git asks for the username
# (<tenancy>/Default/<OCI user name>) and the token on the first command that reaches
# the server. They stay in a cache private to this run (in memory, behind a socket in
# the run's own temporary folder) and are cleared when the run ends: never written to
# disk, never reused by the next person. Manual git commands in the working copies ask
# every time.
#
# One changing run at a time: clone, switch, update, rollback, branch, branch-remove and
# setup-branches take a deploy lock; a second one stops at once and names the run in progress.
# test takes no deploy lock, so a long test never blocks the others: dbt builds wait for the
# build lock, which update and branch also hold while they change a dbt checkout.
#
# Each phase stops at the first problem. Its output is written to
# ~/vm_git_logs/<phase>_<timestamp>.log: hand over that file. Every phase can be re-run.
# ---------------------------------------------------------------------------
set -euo pipefail

SELF=$(readlink -f "${BASH_SOURCE[0]}")              # also when started through the vm-git link
CMD_LINK=/usr/local/bin/vm-git                       # wrapper installed by switch / update airflow
GIT_BASE=https://git.example.com/acme
CRED_TIMEOUT=900                                     # upper bound; the cache ends with the run

DBT_HOME=/opt/dbt
DBT_LIVE=$DBT_HOME/dbt_edp
DBT_STAGE=$DBT_HOME/dbt_edp.git-staging
DBT_RUN=$DBT_HOME/bin/dbt-run
DEPLOY_LOCK=$DBT_HOME/vm_git.lock
# Present in the live dbt folder but produced on the VM, never in git.
DBT_RUNTIME='^(target|logs|dbt_packages)/|^profiles\.yml$|(^|/)__pycache__/|\.log$|^\.user\.yml$'

AF_HOME=/opt/airflow
AF_REPO=$AF_HOME/repo
AF_STAGE=$AF_HOME/repo.git-staging
AF_DAGS_OLD=$AF_HOME/dags
AF_RUN=$AF_HOME/bin/airflow-run
AF_SYSCONF=/etc/sysconfig/airflow
AF_SERVICES="airflow-api airflow-scheduler airflow-dag-processor airflow-triggerer"
AF_HEALTH=http://127.0.0.1:8080/airflow/api/v2/monitor/health
AF_RUNTIME='(^|/)__pycache__/|\.pyc$'

# Feature-branch checkouts. The Airflow ones form the DAG bundle "feature-branches"; its root
# .airflowignore denies everything except the DAG files a branch changed that carry the branch
# block, so a copy of a main DAG can never be parsed under the main DAG id (Airflow gives a DAG
# id to whichever bundle parsed it last).
BR_NAME_RE='^(feature|fix)/[a-z0-9][a-z0-9._-]*$'
DBT_BRANCHES=$DBT_HOME/branches
AF_BRANCHES=$AF_HOME/branches
BR_BUNDLE=feature-branches
BR_IGNORE=$AF_BRANCHES/.airflowignore
BR_MARKER='Path("/opt/airflow/branches")'          # part of the branch block in every DAG file
BR_BUNDLES='[{"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}}, {"name": "'$BR_BUNDLE'", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {"path": "'$AF_BRANCHES'", "refresh_interval": 60}}]'

STAMP=$(date +%Y%m%d_%H%M%S)
PHASE=${1:-}
LOGDIR=$HOME/vm_git_logs
mkdir -p "$LOGDIR"
LOG="$LOGDIR/${PHASE:-usage}_$STAMP.log"
exec > >(tee -a "$LOG") 2>&1
cd /tmp                                              # the airflow user cannot enter ~opc
TMP=$(mktemp -d)                                     # mode 0700: only this user
CRED_SOCK=$TMP/git-credential.sock
cleanup() {
  git credential-cache --socket "$CRED_SOCK" exit >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT
RUN_FROM=${SSH_CLIENT%% *}
printf 'vm_git.sh %s | %s | user %s from %s | script %s\n' "${PHASE:-usage}" "$(date '+%F %T %Z')" \
  "$(id -un)" "${RUN_FROM:-local}" "$(sha256sum "$SELF" | cut -c1-12)"

step() { printf '\n==> %s\n' "$*"; }
ok()   { printf '    OK    %s\n' "$*"; }
warn() { printf '    WARN  %s\n' "$*"; }
die()  { printf '    FAIL  %s\n\nStopped. Log: %s\n' "$*" "$LOG"; exit 1; }
as_airflow() { sudo -u airflow "$@"; }

# git with the token in this run's private cache only: the empty helper drops any helper
# from the system or global config (a "store" helper would write the token to a file).
# The lock descriptors (8 deploy, 9 build) are closed for git, so the cache daemon it
# starts can never keep a lock alive after this run.
g() { git -c credential.helper= -c "credential.helper=cache --timeout=$CRED_TIMEOUT --socket $CRED_SOCK" "$@" 8>&- 9>&-; }

repo_config() {  # $1 working copy: manual git commands there cache nothing and ask every time
  git -C "$1" config --replace-all credential.helper ""
}

deploy_lock() {  # one changing run at a time; held until this run ends
  exec 8>>"$DEPLOY_LOCK"
  flock -n 8 || die "another vm_git.sh run is in progress: $(cat "$DEPLOY_LOCK" 2>/dev/null)"
  printf '%s phase=%s pid=%s user=%s from=%s\n' "$(date '+%F %T %Z')" "$PHASE" "$$" "$(id -un)" \
    "${RUN_FROM:-local}" > "$DEPLOY_LOCK"
}

dbt_perms() {   # as setup_dbt_vm.sh: group dbt shares the folder (opc, ocarun, airflow)
  sudo chgrp -R dbt "$1"
  sudo chmod -R g+rwX "$1"
  sudo find "$1" -type d -exec chmod g+s {} +
}

af_perms() {    # owner opc, group airflow reads (the DAG processor), nobody else
  sudo chown -R opc:airflow "$1"
  sudo chmod -R u+rwX,g+rX,g-w,o-rwx "$1"
  sudo find "$1" -type d -exec chmod g+s {} +
}

# ---------------------------------------------------------------------------
# compare <live folder> <git working copy> <subfolder of the repo, or .> <runtime regex>
# Prints every tracked file that differs from or is missing in the live folder, and every
# live file git does not know. Sets DIFFERS, ADDED, ONLY_VM.
compare() {
  local live=$1 repo=$2 sub=$3 skip=$4 base=$2 f
  DIFFERS=0; ADDED=0; ONLY_VM=0
  if [ "$sub" = . ]; then
    git -C "$repo" ls-files | sort > "$TMP/tracked"
  else
    base=$repo/$sub
    git -C "$repo" ls-files -- "$sub" | sed "s|^$sub/||" | sort > "$TMP/tracked"
  fi
  sudo find "$live" -type f ! -path "$live/.git/*" | sed "s|^$live/||" | { grep -vE "$skip" || true; } | sort > "$TMP/live"
  while IFS= read -r f; do
    if ! sudo test -e "$live/$f"; then
      printf '    added from git    %s\n' "$f"; ADDED=$((ADDED + 1))
    elif ! sudo cmp -s "$live/$f" "$base/$f"; then
      printf '    differs           %s\n' "$f"; DIFFERS=$((DIFFERS + 1))
    fi
  done < "$TMP/tracked"
  while IFS= read -r f; do
    printf '    only on the VM    %s\n' "$f"; ONLY_VM=$((ONLY_VM + 1))
  done < <(comm -13 "$TMP/tracked" "$TMP/live")
  printf '    %s tracked files: %s differ, %s new on the VM, %s VM files not in git\n' \
    "$(wc -l < "$TMP/tracked")" "$DIFFERS" "$ADDED" "$ONLY_VM"
}

compare_both() {  # sets BLOCKING = differing files + VM-only files, over both repositories
  step "dbt: $DBT_STAGE ($(git -C "$DBT_STAGE" rev-parse --abbrev-ref HEAD) @ $(git -C "$DBT_STAGE" rev-parse --short HEAD)) against $DBT_LIVE"
  compare "$DBT_LIVE" "$DBT_STAGE" . "$DBT_RUNTIME"
  BLOCKING=$((DIFFERS + ONLY_VM))
  step "Airflow: $AF_STAGE/dags ($(git -C "$AF_STAGE" rev-parse --abbrev-ref HEAD) @ $(git -C "$AF_STAGE" rev-parse --short HEAD)) against $AF_DAGS_OLD"
  compare "$AF_DAGS_OLD" "$AF_STAGE" dags "$AF_RUNTIME"
  BLOCKING=$((BLOCKING + DIFFERS + ONLY_VM))
}

# Python prelude for reading `airflow ... -o json`: sets rows to the first JSON list in stdin.
# The CLI prints log lines and warnings (timestamped, e.g. the graphviz warning) on stdout
# too, and "No data found" instead of an empty list.
PY_ROWS='
import json, sys
out = sys.stdin.read()
rows = None
for i, ch in enumerate(out):
    if ch == "[" and (i == 0 or out[i - 1] == "\n"):
        try:
            rows = json.JSONDecoder().raw_decode(out, i)[0]
            break
        except ValueError:
            pass
if rows is None and "no data found" in out.lower():
    rows = []
if rows is None:
    sys.exit("no JSON list in the Airflow CLI output:\n" + out[-500:])
'

dags_json() {   # dag_id is_paused fileloc, one DAG per line
  as_airflow "$AF_RUN" dags list -o json 2>/dev/null | python3 -c "$PY_ROWS"'
for d in sorted(rows, key=lambda d: d["dag_id"]):
    print(d["dag_id"], d.get("is_paused"), d.get("fileloc", ""))'
}

import_errors() {  # $1 bundle (default dags-folder = main): one line per import error; nothing when none
  as_airflow "$AF_RUN" dags list-import-errors -B "${1:-dags-folder}" -o json 2>/dev/null | python3 -c "$PY_ROWS"'
for e in rows:
    print(json.dumps(e))'
}

af_restart() {
  sudo systemctl restart $AF_SERVICES
  for _ in $(seq 1 24); do
    st=$(curl -s --max-time 5 "$AF_HEALTH" | python3 -c 'import json, sys
try: print(json.load(sys.stdin)["scheduler"]["status"])
except Exception: print("down")' || true)
    [ "$st" = healthy ] && break
    sleep 5
  done
  [ "$st" = healthy ] || die "Airflow not healthy 2 minutes after the restart (journalctl -u airflow-scheduler -n 50)"
  for s in $AF_SERVICES; do printf '    %-24s %s\n' "$s" "$(systemctl is-active "$s" 2>/dev/null || true)"; done
  ok "Airflow healthy"
}

airflow_idle() {
  n=$(sudo -u postgres psql -d airflow_db -tAc "select count(*) from task_instance where state in
       ('running','queued','scheduled','up_for_retry','up_for_reschedule','restarting','deferred')" 2>/dev/null || echo "?")
  [ "$n" = 0 ] || die "Airflow has $n task(s) in flight: wait until they finish (or check: psql airflow_db, table task_instance)"
  ok "no Airflow task in flight"
}

install_cmd() {  # vm-git runs the script in the Airflow working copy (follows every update)
  # A wrapper, not a symlink: it does not depend on the execute bit of the checked-out file.
  local want="#!/bin/bash
exec bash $AF_REPO/infra/deploy/vm_git.sh \"\$@\""
  if [ -L "$CMD_LINK" ] || [ "$(cat "$CMD_LINK" 2>/dev/null)" != "$want" ]; then
    sudo rm -f "$CMD_LINK"                           # never write through an old symlink
    printf '%s\n' "$want" | sudo tee "$CMD_LINK" >/dev/null
    sudo chmod 0755 "$CMD_LINK"
    ok "command vm-git runs $AF_REPO/infra/deploy/vm_git.sh"
  fi
}

dbt_results() {  # $1 project folder (default main): summary of its last run_results.json; non-zero if anything failed
  "$DBT_HOME/.venv/bin/python" - "${1:-$DBT_LIVE}/target/run_results.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
print(f"    run_results {r['metadata']['generated_at']}  ({r.get('elapsed_time', 0):.0f}s)")
for n in sorted(r["results"], key=lambda n: n["unique_id"]):
    rows = (n.get("adapter_response") or {}).get("rows_affected", "")
    print(f"    {n['status']:<8} {n.get('execution_time') or 0:7.1f}s  rows={rows!s:<8} {n['unique_id']}")
bad = [n for n in r["results"] if n["status"] in ("error", "fail", "runtime error", "skipped")]
warn = [n for n in r["results"] if n["status"] == "warn"]
print(f"    {len(r['results'])} nodes: {len(bad)} failed or skipped, {len(warn)} warnings")
for n in bad:
    print(f"    FAILED {n['unique_id']}: {(n.get('message') or '').strip()[:300]}")
sys.exit(1 if bad else 0)
PY
}

install_dbt_run() {  # $1 backup suffix
  if ! cmp -s "$DBT_LIVE/infra/dbt-run.sh" "$DBT_RUN"; then
    sudo cp -p "$DBT_RUN" "$DBT_RUN.$1"
    sudo install -o opc -g dbt -m 0750 "$DBT_LIVE/infra/dbt-run.sh" "$DBT_RUN"
    ok "dbt-run reinstalled from git (previous one: $DBT_RUN.$1)"
  else
    ok "dbt-run already matches git"
  fi
}

verify_dbt() {  # $1 project folder (default main)
  local dir=${1:-$DBT_LIVE}
  export DBT_PROJECT_DIR=$dir
  "$DBT_RUN" debug | tail -3 | sed 's/^/    /' || die "dbt-run debug failed"
  n=$("$DBT_RUN" --quiet ls --resource-type model --output name 2>/dev/null | grep -c . || true)   # --quiet: names only, no log lines
  unset DBT_PROJECT_DIR
  [ "$n" -gt 0 ] || die "dbt ls lists no models"
  ok "dbt parses $dir: $n models"
  [ -z "$(git -C "$dir" status --porcelain)" ] || { git -C "$dir" status --short; die "$dir has changes after the build (above)"; }
  ok "working copy clean"
}

wait_dags() {  # $1 file with the DAG list from before; every main DAG back, same pause state, read from repo/dags
  for _ in $(seq 1 72); do
    dags_json > "$TMP/dags_after"
    missing=$(comm -23 <(awk -v b="$AF_BRANCHES/" 'index($3, b) != 1 {print $1, $2}' "$1" | sort) \
                       <(awk -v p="$AF_REPO/dags/" 'index($3, p) == 1 {print $1, $2}' "$TMP/dags_after" | sort))
    [ -z "$missing" ] && break
    sleep 5
  done
  sed 's/^/    /' "$TMP/dags_after"
  [ -z "$missing" ] || die "not (yet) listed from $AF_REPO/dags with the same pause state: $missing"
  ok "every DAG is read from $AF_REPO/dags, pause states unchanged"
  errs=$(import_errors) || die "could not read the import errors"
  [ -z "$errs" ] || { echo "$errs" | sed 's/^/    /'; die "import errors (above)"; }
  ok "no import errors"
}

# ---------------------------------------------------------------------------
check() {
  step "Environment"
  [ "$(id -un)" = opc ] || die "run as opc (now: $(id -un))"; ok "user opc on $(hostname)"
  git --version | sed 's/^/    /'
  for c in flock curl python3; do command -v "$c" >/dev/null || die "$c not installed"; done; ok "flock, curl, python3"
  for p in "$DBT_RUN" "$DBT_LIVE/dbt_project.yml" "$DBT_HOME/.env" "$AF_RUN" "$AF_SYSCONF"; do
    sudo test -e "$p" || die "missing $p"
  done; ok "dbt and Airflow paths present"
  if [ -d "$DBT_LIVE/.git" ]; then ok "$DBT_LIVE is already a git working copy (use status / update)"; else ok "$DBT_LIVE is a plain folder (to be replaced by a clone)"; fi
  if sudo test -d "$AF_REPO/.git"; then ok "$AF_REPO already exists (use status / update)"; else ok "$AF_REPO does not exist yet"; fi
  sudo grep -E '^AIRFLOW__CORE__DAGS_FOLDER=' "$AF_SYSCONF" | sed 's/^/    current: /' || ok "DAGS_FOLDER not set: Airflow reads $AF_DAGS_OLD"

  step "Credential helpers already configured for opc (a 'store' helper writes tokens to disk)"
  git config --show-origin --get-all credential.helper | sed 's/^/    /' || ok "none"
  [ ! -e "$HOME/.git-credentials" ] || warn "$HOME/.git-credentials exists: a stored token; delete it unless it is meant to be there"

  step "Network path to OCI DevOps"
  code=$(curl -sS -o /dev/null -w '%{http_code}' --max-time 20 "$GIT_BASE/dbt_edp/info/refs?service=git-upload-pack" || true)
  case "$code" in
    401|403) ok "HTTPS reaches the git server (HTTP $code without a credential, as expected)" ;;
    000|"")  die "no HTTPS connection to ${GIT_BASE%%/namespaces*} (DNS, route or egress)" ;;
    *)       warn "git server answered HTTP $code (expected 401)" ;;
  esac

  step "Airflow"
  for s in $AF_SERVICES; do printf '    %-24s %s\n' "$s" "$(systemctl is-active "$s" 2>/dev/null || true)"; done
  dags_json | sed 's/^/    /'
}

# ---------------------------------------------------------------------------
phase_clone() {
  local dbt_branch=${2:-} af_branch=${3:-}
  [ -n "$dbt_branch" ] && [ -n "$af_branch" ] || die "usage: $0 clone <dbt_edp branch> <airflow_edp branch>"
  deploy_lock
  check
  [ ! -d "$DBT_LIVE/.git" ] || die "$DBT_LIVE is already a git working copy: use update"
  ! sudo test -d "$AF_REPO" || die "$AF_REPO already exists: use update"

  step "Clone dbt_edp ($dbt_branch) into $DBT_STAGE"
  rm -rf "$DBT_STAGE"
  ( umask 0002; g clone --branch "$dbt_branch" "$GIT_BASE/dbt_edp" "$DBT_STAGE" ) || die "clone of dbt_edp failed"
  git -C "$DBT_STAGE" config core.sharedRepository group
  repo_config "$DBT_STAGE"
  dbt_perms "$DBT_STAGE"
  git -C "$DBT_STAGE" log --oneline -1 | sed 's/^/    /'

  step "Clone airflow_edp ($af_branch) into $AF_STAGE"
  sudo rm -rf "$AF_STAGE"
  sudo install -d -o opc -g airflow -m 2750 "$AF_STAGE"
  ( umask 0027; g clone --branch "$af_branch" "$GIT_BASE/airflow_edp" "$AF_STAGE" ) || die "clone of airflow_edp failed"
  repo_config "$AF_STAGE"
  af_perms "$AF_STAGE"
  git -C "$AF_STAGE" log --oneline -1 | sed 's/^/    /'

  compare_both
  if [ "$BLOCKING" -eq 0 ]; then
    ok "git matches what runs now (new files only): switch is safe"
  else
    warn "$BLOCKING file(s) differ or exist only on the VM (above). Check each one; then either fix git"
    warn "and clone again, or accept: switch --accept-diff (the old folders are kept for rollback)"
  fi
}

# ---------------------------------------------------------------------------
phase_switch() {
  local accept=${2:-}
  deploy_lock
  [ -d "$DBT_STAGE/.git" ] && sudo test -d "$AF_STAGE/.git" || die "no staging clones: run clone first"
  compare_both
  if [ "$BLOCKING" -ne 0 ] && [ "$accept" != --accept-diff ]; then
    die "$BLOCKING file(s) differ or exist only on the VM (above); re-run with --accept-diff to go ahead"
  fi

  step "Nothing may be running"
  airflow_idle
  dags_json > "$TMP/dags_before"
  exec 9>"$DBT_HOME/build.lock"
  flock -w 60 9 || die "a dbt build holds $DBT_HOME/build.lock"
  ok "holding the dbt build lock"

  step "dbt: $DBT_STAGE -> $DBT_LIVE (old folder: $DBT_LIVE.pre-git-$STAMP)"
  cp -p "$DBT_LIVE/profiles.yml" "$DBT_STAGE/profiles.yml"
  for d in target dbt_packages logs; do
    if [ -d "$DBT_LIVE/$d" ]; then sudo cp -a "$DBT_LIVE/$d" "$DBT_STAGE/"; fi
  done
  mv "$DBT_LIVE" "$DBT_LIVE.pre-git-$STAMP"
  mv "$DBT_STAGE" "$DBT_LIVE"
  dbt_perms "$DBT_LIVE"
  install_dbt_run "pre-git-$STAMP"
  flock -u 9
  verify_dbt

  step "Airflow: $AF_STAGE -> $AF_REPO, DAGS_FOLDER -> $AF_REPO/dags"
  sudo mv "$AF_STAGE" "$AF_REPO"
  sudo cp -p "$AF_SYSCONF" "$AF_SYSCONF.bak-pre-git-$STAMP"
  if sudo grep -qE '^AIRFLOW__CORE__DAGS_FOLDER=' "$AF_SYSCONF"; then
    sudo sed -i "s|^AIRFLOW__CORE__DAGS_FOLDER=.*|AIRFLOW__CORE__DAGS_FOLDER=$AF_REPO/dags|" "$AF_SYSCONF"
  else
    printf '%s\n' "# DAGs come from the git working copy of airflow_edp" "AIRFLOW__CORE__DAGS_FOLDER=$AF_REPO/dags" \
      | sudo tee -a "$AF_SYSCONF" >/dev/null
  fi
  sudo mv "$AF_DAGS_OLD" "$AF_DAGS_OLD.pre-git-$STAMP"
  ok "settings backed up to $AF_SYSCONF.bak-pre-git-$STAMP; old DAG folder: $AF_DAGS_OLD.pre-git-$STAMP"
  af_restart
  got=$(as_airflow "$AF_RUN" config get-value core dags_folder 2>/dev/null | tail -1)
  [ "$got" = "$AF_REPO/dags" ] || die "Airflow reports dags_folder '$got'"
  ok "dags_folder = $got"
  install_cmd

  step "Wait until every DAG is read from git (the DAG processor rescans every few minutes; up to 6)"
  wait_dags "$TMP/dags_before"

  printf '\n    Switched. Rollback, if ever needed:  bash %s rollback %s\n' "$SELF" "$STAMP"
}

# ---------------------------------------------------------------------------
phase_rollback() {
  local s=${2:-}
  [ -n "$s" ] && [ -d "$DBT_LIVE.pre-git-$s" ] || die "usage: $0 rollback <stamp of the switch> (folders: $(ls -d "$DBT_LIVE".pre-git-* 2>/dev/null | tr '\n' ' '))"
  deploy_lock
  airflow_idle
  dags_json > "$TMP/dags_before"

  step "dbt: back to $DBT_LIVE.pre-git-$s (the git copy moves to $DBT_LIVE.git-$STAMP)"
  exec 9>"$DBT_HOME/build.lock"
  flock -w 60 9 || die "a dbt build holds $DBT_HOME/build.lock"
  mv "$DBT_LIVE" "$DBT_LIVE.git-$STAMP"
  mv "$DBT_LIVE.pre-git-$s" "$DBT_LIVE"
  if sudo test -e "$DBT_RUN.pre-git-$s"; then sudo cp -p "$DBT_RUN.pre-git-$s" "$DBT_RUN"; ok "previous dbt-run restored"; fi
  flock -u 9
  "$DBT_RUN" debug | tail -1 | sed 's/^/    /' || die "dbt-run debug failed"

  step "Airflow: back to $AF_DAGS_OLD and the settings from before the switch"
  sudo test -e "$AF_SYSCONF.bak-pre-git-$s" || die "missing $AF_SYSCONF.bak-pre-git-$s"
  sudo cp -p "$AF_SYSCONF.bak-pre-git-$s" "$AF_SYSCONF"
  sudo mv "$AF_DAGS_OLD.pre-git-$s" "$AF_DAGS_OLD"
  sudo mv "$AF_REPO" "$AF_REPO.git-$STAMP"
  af_restart
  ok "rolled back; the git copies are kept as $DBT_LIVE.git-$STAMP and $AF_REPO.git-$STAMP"
}

# ---------------------------------------------------------------------------
repo_status() {  # $1 label, $2 working copy
  local b
  step "$1: $2"
  if ! sudo test -d "$2/.git"; then warn "not a git working copy"; return; fi
  b=$(git -C "$2" rev-parse --abbrev-ref HEAD)
  printf '    branch    %s\n    commit    %s\n' "$b" "$(git -C "$2" log --oneline -1)"
  printf '    origin    %s (as of the last fetch)\n' "$(git -C "$2" log --oneline -1 "origin/$b" 2>/dev/null || echo '-')"
  printf '    behind %s, ahead %s\n' "$(git -C "$2" rev-list --count "HEAD..origin/$b" 2>/dev/null || echo '?')" \
    "$(git -C "$2" rev-list --count "origin/$b..HEAD" 2>/dev/null || echo '?')"
  if [ -n "$(git -C "$2" status --porcelain)" ]; then git -C "$2" status --short | sed 's/^/    /'; warn "local changes (above)"; else ok "no local changes"; fi
}

phase_status() {
  repo_status dbt "$DBT_LIVE"
  repo_status Airflow "$AF_REPO"
  sudo grep -E '^AIRFLOW__CORE__DAGS_FOLDER=' "$AF_SYSCONF" | sed 's/^/    /' || true
  phase_branches
}

# ---------------------------------------------------------------------------
checkout_head() {  # $1 working copy, $2 branch: fetch, refuse local edits/commits, check out the branch head
  local wc=$1 b=$2
  repo_config "$wc"
  [ -z "$(git -C "$wc" status --porcelain)" ] || { git -C "$wc" status --short; die "local changes in $wc (above): commit them through git from a laptop instead"; }
  g -C "$wc" fetch --prune origin || die "fetch failed"
  git -C "$wc" rev-parse -q --verify "origin/$b" >/dev/null || die "no branch $b on origin"
  if git -C "$wc" rev-parse -q --verify "refs/heads/$b" >/dev/null; then
    n=$(git -C "$wc" rev-list --count "origin/$b..$b")
    [ "$n" -eq 0 ] || die "$b has $n local commit(s) not on origin"
  fi
  OLD=$(git -C "$wc" rev-parse HEAD)
  git -C "$wc" checkout -q -B "$b" "origin/$b"
  NEW=$(git -C "$wc" rev-parse HEAD)
  if [ "$OLD" = "$NEW" ]; then ok "already at $b @ $(git -C "$wc" rev-parse --short HEAD)"; return; fi
  printf '    %s -> %s (%s)\n' "${OLD:0:7}" "${NEW:0:7}" "$b"
  git -C "$wc" log --oneline "$OLD..$NEW" | sed 's/^/      /'
  git -C "$wc" diff --stat "$OLD" "$NEW" | sed 's/^/    /'
}

phase_update() {
  local what=${2:-} b=${3:-main} shared=${4:-}
  # Feature Branch workflow: the shared working copies run main; a branch is tested in its
  # own checkouts (vm-git branch). --shared is the EDP team's override for the rare change
  # that cannot be tested in a checkout; the schedules then run that branch.
  if [ "$b" = --shared ]; then die "usage: $0 update dbt|airflow [<branch> --shared]"; fi
  if [ "$b" != main ] && [ "$shared" != --shared ]; then
    die "the shared working copies stay on main. Test $b in its own checkouts: vm-git branch $b
          (EDP team only, to put the shared copy itself on $b: vm-git update $what $b --shared)"
  fi
  [ "$b" = main ] || warn "the shared $what working copy goes to $b: the scheduled DAGs run it until 'vm-git update $what'"
  deploy_lock
  case "$what" in
    dbt)
      [ -d "$DBT_LIVE/.git" ] || die "$DBT_LIVE is not a git working copy: run clone and switch first"
      step "dbt: update $DBT_LIVE to origin/$b (holding the build lock)"
      exec 9>"$DBT_HOME/build.lock"
      flock -w "${DBT_LOCK_WAIT:-3600}" 9 || die "a dbt build holds $DBT_HOME/build.lock"
      ( umask 0002; checkout_head "$DBT_LIVE" "$b" )
      dbt_perms "$DBT_LIVE"
      install_dbt_run "bak-$STAMP"
      flock -u 9
      verify_dbt
      ;;
    airflow)
      sudo test -d "$AF_REPO/.git" || die "$AF_REPO is not a git working copy: run clone and switch first"
      dags_json > "$TMP/dags_before"
      before=$(git -C "$AF_REPO" rev-parse HEAD)
      step "Airflow: update $AF_REPO to origin/$b"
      ( umask 0027; checkout_head "$AF_REPO" "$b" )
      af_perms "$AF_REPO"
      install_cmd
      if ! git -C "$AF_REPO" diff --quiet "$before" HEAD -- infra/deploy/vm_git.sh; then
        warn "vm_git.sh itself changed: this run used the previous version; run 'vm-git update airflow' once more"
        warn "to repeat the checks with the new one"
      fi
      step "Installed files that differ from git (not changed by this script; see README, Deployment)"
      for pair in "infra/airflow-run.sh:$AF_RUN" $(cd "$AF_REPO/infra/systemd" && for f in *.service; do printf 'infra/systemd/%s:/etc/systemd/system/%s ' "$f" "$f"; done); do
        src=${pair%%:*}; dst=${pair#*:}
        if ! sudo cmp -s "$AF_REPO/$src" "$dst"; then warn "$dst differs from $src"; fi
      done
      step "DAGs (new DAG files start paused; the DAG processor rescans every few minutes; up to 6)"
      wait_dags "$TMP/dags_before"
      ;;
    *) die "usage: $0 update dbt|airflow" ;;
  esac
}

# ---------------------------------------------------------------------------
# Feature-branch checkouts
br_slug() {  # $1 branch name; sets SLUG, the folder name and DAG id suffix (feature/x -> feature-x)
  [[ $1 =~ $BR_NAME_RE ]] || die "branch names are feature/<short-name> or fix/<short-name> (lower case, digits, . _ -): '$1'"
  SLUG=${1//\//-}
}

br_enabled() {
  sudo test -f "$BR_IGNORE" || die "feature-branch checkouts are not set up on this VM yet (EDP team: bash $SELF setup-branches)"
}

br_on_origin() {  # $1 repository, $2 branch: 0 if the branch exists, 1 if not; stops on any other git error
  local rc=0
  g ls-remote --exit-code --heads "$GIT_BASE/$1" "$2" >/dev/null || rc=$?
  case "$rc" in
    0) return 0 ;;
    2) return 1 ;;                                   # --exit-code: no matching ref
    *) die "git ls-remote $1 failed (exit $rc): username, token or network" ;;
  esac
}

br_dag_files() {  # $1 Airflow branch checkout: dags/*.py the branch changed (against its merge base with main)
  local wc=$1 base
  base=$(git -C "$wc" merge-base origin/main HEAD 2>/dev/null) || return 0
  git -C "$wc" diff --name-only --diff-filter=AMR "$base" HEAD -- 'dags/*.py'
}

br_write_ignore() {  # $1 optional slug to leave out entirely (while its checkout changes)
  # Deny by default; re-include, per checkout, the changed DAG files that carry the branch block.
  local skip=${1:-} wc slug f
  {
    printf '%s\n' "# Written by vm_git.sh (branch, branch-remove); never edit by hand." \
      "# Airflow parses only the DAG files a branch changed that carry the branch block" \
      "# (DAG id <dag_id>__<branch>, no schedule). Everything else is ignored." \
      "/*.py" "/*/*" "!/*/dags/" "/*/dags/*"
    for wc in "$AF_BRANCHES"/*/; do
      wc=${wc%/}; slug=${wc##*/}
      [ -d "$wc/.git" ] && [ "$slug" != "$skip" ] || continue
      while IFS= read -r f; do
        if grep -qF "$BR_MARKER" "$wc/$f"; then printf '!/%s/%s\n' "$slug" "$f"; fi
      done < <(br_dag_files "$wc")
    done
  } > "$TMP/airflowignore"
  sudo install -o opc -g airflow -m 0640 "$TMP/airflowignore" "$BR_IGNORE.new"
  sudo mv -f "$BR_IGNORE.new" "$BR_IGNORE"
}

br_dbt() {  # $1 branch, $2 slug
  local b=$1 wc=$DBT_BRANCHES/$2
  step "dbt: $wc ($b)"
  exec 9>"$DBT_HOME/build.lock"
  flock -w "${DBT_LOCK_WAIT:-3600}" 9 || die "a dbt build holds $DBT_HOME/build.lock"
  if [ ! -d "$wc/.git" ]; then
    ( umask 0002; g clone --quiet --branch "$b" "$GIT_BASE/dbt_edp" "$wc" ) || die "clone of dbt_edp $b failed"
    git -C "$wc" config core.sharedRepository group
    repo_config "$wc"
    git -C "$wc" log --oneline -1 | sed 's/^/    cloned  /'
  else
    ( umask 0002; checkout_head "$wc" "$b" )
  fi
  cp -p "$DBT_LIVE/profiles.yml" "$wc/profiles.yml"   # same target and settings as main
  dbt_perms "$wc"
  flock -u 9
  verify_dbt "$wc"
}

br_airflow() {  # $1 branch, $2 slug; sets BR_FILES (DAG files loaded from the checkout)
  local b=$1 slug=$2 wc=$AF_BRANCHES/$2 f
  step "Airflow: $wc ($b)"
  br_write_ignore "$slug"                         # nothing of this checkout is parsed while it changes
  if ! sudo test -d "$wc/.git"; then
    ( umask 0027; g clone --quiet --branch "$b" "$GIT_BASE/airflow_edp" "$wc" ) || die "clone of airflow_edp $b failed"
    repo_config "$wc"
    git -C "$wc" log --oneline -1 | sed 's/^/    cloned  /'
  else
    ( umask 0027; checkout_head "$wc" "$b" )
  fi
  af_perms "$wc"
  BR_FILES=0
  while IFS= read -r f; do
    if grep -qF "$BR_MARKER" "$wc/$f"; then
      ok "loaded as a branch DAG: $f"; BR_FILES=$((BR_FILES + 1))
    else
      warn "NOT loaded: $f has no branch block (README, 'Creating a new DAG'); add it and push"
    fi
  done < <(br_dag_files "$wc")
  [ "$BR_FILES" -gt 0 ] || ok "the branch changes no DAG file: nothing to load"
  br_write_ignore
}

br_wait_dags() {  # $1 slug, $2 number of DAG files expected from its checkout
  local slug=$1 n=$2 wc=$AF_BRANCHES/$1 got=0 bad errs
  [ "$n" -gt 0 ] || return 0
  step "Branch DAGs (the DAG processor looks for new files every 60 s; up to 4 minutes)"
  for _ in $(seq 1 48); do
    dags_json | awk -v p="$wc/dags/" 'index($3, p) == 1' > "$TMP/dags_br"
    got=$(awk '{print $3}' "$TMP/dags_br" | sort -u | grep -c . || true)
    [ "$got" -ge "$n" ] && break
    sleep 5
  done
  sed 's/^/    /' "$TMP/dags_br"
  bad=$(awk -v s="__$slug" 'substr($1, length($1) - length(s) + 1) != s {print $1}' "$TMP/dags_br")
  if [ -n "$bad" ]; then
    br_write_ignore "$slug"
    die "DAG id(s) without the suffix __$slug: $bad. Blocked again; the main DAG of that id is restored at its next parse. Fix the branch block."
  fi
  errs=$(import_errors "$BR_BUNDLE" | grep -F "\"$slug/" || true)
  [ -z "$errs" ] || { echo "$errs" | sed 's/^/    /'; die "import errors in the branch DAGs (above)"; }
  [ "$got" -ge "$n" ] || die "only $got of $n DAG file(s) listed after 4 minutes (vm-git test dags)"
  ok "$got branch DAG file(s) listed, no import errors. Branch DAGs have no schedule: unpause, then vm-git test dag <dag_id>"
}

phase_branch() {
  local b=${2:-} slug found=0
  [ -n "$b" ] || die "usage: $0 branch <feature/... or fix/... branch>"
  [ "$b" != main ] || die "main runs in the shared working copies: vm-git update dbt|airflow"
  br_slug "$b"; slug=$SLUG
  br_enabled
  deploy_lock
  if br_on_origin dbt_edp "$b"; then br_dbt "$b" "$slug"; found=1; else step "dbt"; ok "dbt_edp has no branch $b: no dbt checkout (branch DAGs use main's dbt)"; fi
  if br_on_origin airflow_edp "$b"; then
    br_airflow "$b" "$slug"; found=1
    br_wait_dags "$slug" "$BR_FILES"
  else
    step "Airflow"; ok "airflow_edp has no branch $b: no Airflow checkout"
  fi
  [ "$found" = 1 ] || die "neither repository has a branch $b on origin (pushed?)"
}

br_merged() {  # $1 checkout: "merged" when everything on the branch is in origin/main (squash merges too)
  local t
  t=$(git -C "$1" merge-tree --write-tree origin/main HEAD 2>/dev/null | head -1) || { echo "?"; return; }
  [ "$t" = "$(git -C "$1" rev-parse 'origin/main^{tree}')" ] && echo merged || echo "not merged"
}

phase_branches() {
  local root wc
  for root in "$DBT_BRANCHES" "$AF_BRANCHES"; do
    step "$root"
    sudo test -d "$root" || { ok "not set up"; continue; }
    for wc in "$root"/*/; do
      wc=${wc%/}
      [ -d "$wc/.git" ] || continue
      printf '    %-40s %s  %s, as of the last fetch\n' "$(git -C "$wc" rev-parse --abbrev-ref HEAD)" \
        "$(git -C "$wc" log -1 --format='%h %cs %an' HEAD)" "$(br_merged "$wc")"
    done
  done
}

phase_branch_remove() {
  local b=${2:-} slug n
  [ -n "$b" ] || die "usage: $0 branch-remove <branch>"
  br_slug "$b"; slug=$SLUG
  br_enabled
  deploy_lock
  n=$(sudo -u postgres psql -d airflow_db -tAc "select count(*) from dag_run where dag_id like '%\_\_$slug' and state in ('queued','running')" 2>/dev/null || echo "?")
  [ "$n" = 0 ] || die "$n run(s) of DAGs of $b are queued or running: wait until they end"
  step "Airflow: $AF_BRANCHES/$slug"
  if sudo test -d "$AF_BRANCHES/$slug"; then
    br_write_ignore "$slug"
    sudo rm -rf "$AF_BRANCHES/$slug"
    br_write_ignore
    ok "removed; its DAGs leave the list at the next scan of the bundle"
  else ok "no checkout"; fi
  step "dbt: $DBT_BRANCHES/$slug"
  if [ -d "$DBT_BRANCHES/$slug" ]; then
    exec 9>"$DBT_HOME/build.lock"
    flock -w "${DBT_LOCK_WAIT:-3600}" 9 || die "a dbt build holds $DBT_HOME/build.lock"
    sudo rm -rf "$DBT_BRANCHES/$slug"
    flock -u 9
    ok "removed (its models stay in DBT_EDP; drop any that main does not have)"
  else ok "no checkout"; fi
}

phase_setup_branches() {  # once per VM: the folders, the deny-by-default ignore file, the second DAG bundle
  [ "$(id -un)" = opc ] || die "run as opc"
  deploy_lock
  step "Folders"
  sudo install -d -o opc -g dbt -m 2775 "$DBT_BRANCHES"
  sudo install -d -o opc -g airflow -m 2750 "$AF_BRANCHES"
  sudo test -f "$BR_IGNORE" || br_write_ignore
  ok "$DBT_BRANCHES (opc:dbt), $AF_BRANCHES (opc:airflow), $BR_IGNORE"
  step "DAG bundle $BR_BUNDLE in $AF_SYSCONF"
  if sudo grep -q "\"$BR_BUNDLE\"" "$AF_SYSCONF"; then
    ok "already configured"
  else
    airflow_idle
    dags_json > "$TMP/dags_before"
    sudo cp -p "$AF_SYSCONF" "$AF_SYSCONF.bak-branches-$STAMP"
    printf '%s\n' "# Two DAG bundles: main (dags_folder) and the feature-branch checkouts (vm_git.sh setup-branches)" \
      "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='$BR_BUNDLES'" | sudo tee -a "$AF_SYSCONF" >/dev/null
    ok "added (backup: $AF_SYSCONF.bak-branches-$STAMP)"
    af_restart
    wait_dags "$TMP/dags_before"
  fi
  as_airflow "$AF_RUN" config get-value dag_processor dag_bundle_config_list 2>/dev/null | tail -1 | grep -qF "\"$BR_BUNDLE\"" \
    || die "Airflow does not report the bundle $BR_BUNDLE (airflow-run config get-value dag_processor dag_bundle_config_list)"
  ok "Airflow reads the bundles dags-folder and $BR_BUNDLE"
}

# ---------------------------------------------------------------------------
phase_test() {
  local what=${2:-}
  case "$what" in
    dbt)
      [ $# -ge 3 ] || die "usage: $0 test dbt <selection> [dbt build options], e.g. test dbt tag:project_<x>"
      local args=("${@:3}")
      [[ ${args[0]} == -* ]] || args=(--select "${args[@]}")
      step "dbt build ${args[*]}  ($(git -C "$DBT_LIVE" rev-parse --abbrev-ref HEAD) @ $(git -C "$DBT_LIVE" rev-parse --short HEAD); waits for the build lock)"
      set +e; "$DBT_RUN" build "${args[@]}"; rc=$?; set -e
      step "Result"
      dbt_results || die "dbt build reported failures (above)"
      [ "$rc" -eq 0 ] || die "dbt build exited with $rc"
      ok "dbt build passed"
      ;;
    branch)
      local b=${3:-} wc
      [ -n "$b" ] && [ $# -ge 4 ] || die "usage: $0 test branch <branch> <selection> [dbt build options], e.g. test branch feature/x tag:project_x"
      br_slug "$b"; wc=$DBT_BRANCHES/$SLUG
      [ -d "$wc/.git" ] || die "no dbt checkout of $b: vm-git branch $b"
      local args=("${@:4}")
      [[ ${args[0]} == -* ]] || args=(--select "${args[@]}")
      [[ ${args[*]} == *tag:project_* ]] || warn "the selection is not a project tag: a branch builds only its own project (README, Feature branches)"
      step "dbt build ${args[*]}  ($b @ $(git -C "$wc" rev-parse --short HEAD) in $wc; waits for the build lock)"
      ok "the checkout is as of the last 'vm-git branch $b'; run that first to pick up new commits"
      set +e; DBT_PROJECT_DIR=$wc "$DBT_RUN" build "${args[@]}"; rc=$?; set -e
      step "Result"
      dbt_results "$wc" || die "dbt build reported failures (above)"
      [ "$rc" -eq 0 ] || die "dbt build exited with $rc"
      ok "dbt build passed"
      ;;
    dags)
      step "DAGs read from $AF_REPO/dags ($(git -C "$AF_REPO" rev-parse --abbrev-ref HEAD) @ $(git -C "$AF_REPO" rev-parse --short HEAD)) and branch checkouts"
      dags_json | sed 's/^/    /'
      errs=$(import_errors) || die "could not read the import errors"
      [ -z "$errs" ] || { echo "$errs" | sed 's/^/    /'; die "import errors (above)"; }
      ok "no import errors in main"
      if sudo test -f "$BR_IGNORE"; then
        errs=$(import_errors "$BR_BUNDLE") || die "could not read the import errors of $BR_BUNDLE"
        if [ -n "$errs" ]; then echo "$errs" | sed 's/^/    /'; warn "import errors in branch DAGs (above)"; else ok "no import errors in branch DAGs"; fi
      fi
      ;;
    dag)
      local dag=${3:-}
      [ -n "$dag" ] || die "usage: $0 test dag <dag_id>"
      dags_json > "$TMP/dags"
      line=$(awk -v d="$dag" '$1 == d' "$TMP/dags")
      [ -n "$line" ] || die "DAG $dag is not listed (vm-git test dags)"
      [ "$(echo "$line" | awk '{print $2}')" = False ] || die "DAG $dag is paused, and a run of a paused DAG stays queued. Unpausing also starts its schedule: sudo -u airflow $AF_RUN dags unpause $dag"
      active=$(sudo -u postgres psql -d airflow_db -tAc "select count(*) from dag_run where dag_id = '$dag' and state in ('queued','running')" 2>/dev/null || echo "?")
      [ "$active" = 0 ] || die "DAG $dag has $active run(s) queued or running: wait until they end"
      run_id="manual__vmgit_$STAMP"
      step "Trigger $dag ($(git -C "$AF_REPO" rev-parse --short HEAD)), run $run_id"
      as_airflow "$AF_RUN" dags trigger "$dag" -r "$run_id" >/dev/null 2>&1 || die "trigger failed"
      ok "triggered"
      step "Follow the run (every 60 s, up to ${TEST_DAG_HOURS:-3} h)"
      last=""; state=""
      for _ in $(seq 1 $(( ${TEST_DAG_HOURS:-3} * 60 ))); do
        states=$(as_airflow "$AF_RUN" tasks states-for-dag-run "$dag" "$run_id" -o json 2>/dev/null \
                 | python3 -c "$PY_ROWS"'
print(" ".join("%s=%s" % (r.get("task_id"), r.get("state")) for r in rows))' 2>/dev/null || true)
        state=$(as_airflow "$AF_RUN" dags state "$dag" "$run_id" 2>/dev/null | grep -oE '\b(queued|running|success|failed)\b' | tail -1 || true)
        if [ "$states $state" != "$last" ]; then printf '    %s  run=%s  %s\n' "$(date +%H:%M:%S)" "${state:-?}" "$states"; last="$states $state"; fi
        case "$state" in success|failed) break ;; esac
        sleep 60
      done
      if [ "$state" != success ]; then
        for t in $(echo "$states" | tr ' ' '\n' | grep -E '=(failed|upstream_failed|up_for_retry)$' | cut -d= -f1); do
          f=$(sudo find "$AF_HOME/logs" -path "*dag_id=$dag/run_id=$run_id/task_id=$t/*" -name '*.log' 2>/dev/null | sort | tail -1)
          if [ -n "$f" ]; then printf '\n    --- %s (%s) ---\n' "$t" "$f"; sudo tail -n 30 "$f" | sed 's/^/    /'; fi
        done
        die "run $run_id ended '${state:-unknown}' (task logs above)"
      fi
      ok "run $run_id succeeded"
      ;;
    *) die "usage: $0 test dbt <selection> | test branch <branch> <selection> | test dags | test dag <dag_id>" ;;
  esac
}

# ---------------------------------------------------------------------------
case "$PHASE" in
  check)    check ;;
  clone)    phase_clone "$@" ;;
  switch)   phase_switch "$@" ;;
  rollback) phase_rollback "$@" ;;
  status)   phase_status ;;
  update)   phase_update "$@" ;;
  test)     phase_test "$@" ;;
  branch)   phase_branch "$@" ;;
  branches) phase_branches ;;
  branch-remove)  phase_branch_remove "$@" ;;
  setup-branches) phase_setup_branches ;;
  *)        [ -z "$PHASE" ] || printf 'Unknown phase "%s".\n\n' "$PHASE"
            awk 'NR > 1 && /^#/ { print; next } NR > 1 { exit }' "$SELF"; exit 2 ;;
esac
printf '\nPhase "%s" finished. Log: %s\n' "$PHASE" "$LOG"
