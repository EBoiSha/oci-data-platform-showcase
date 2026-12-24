#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Package the outputs of the last dbt runs into one file to download and hand
# back for analysis: run results, the dbt log, the static docs site and the
# list of stored test failures. Contains no credentials.
#
#   Run as opc:   bash /opt/dbt/dbt_edp/infra/collect_results.sh
#   Result:       ~/dbt_results_<timestamp>.tgz
# ---------------------------------------------------------------------------
set -euo pipefail

DBT_HOME="${DBT_HOME:-/opt/dbt}"
PROJECT="$DBT_HOME/dbt_edp"
STAMP=$(date +%Y%m%d_%H%M%S)
WORK=$(mktemp -d)
OUT="$HOME/dbt_results_$STAMP.tgz"

# `docs generate` overwrites run_results.json, so the build's copy is saved
# separately (cp docs/target/run_results.json docs/target/run_results_build.json).
cp "$PROJECT/docs/target/run_results.json" "$WORK/" 2>/dev/null || echo "no run_results.json yet"
cp "$PROJECT/docs/target/run_results_build.json" "$WORK/" 2>/dev/null || echo "no saved build results (run_results_build.json)"
cp "$PROJECT/docs/target/static_index.html" "$WORK/dbt_docs.html" 2>/dev/null || echo "no static docs (run: dbt-run docs generate --static)"
cp "$DBT_HOME/logs/dbt.log" "$WORK/dbt.log" 2>/dev/null || echo "no dbt.log"

# One line per node of the last run: status, timing, failures, message.
RESULTS="$PROJECT/docs/target/run_results_build.json"
[ -f "$RESULTS" ] || RESULTS="$PROJECT/docs/target/run_results.json"
"$DBT_HOME/.venv/bin/python" - "$RESULTS" > "$WORK/summary.txt" <<'PY' || true
import json, sys
r = json.load(open(sys.argv[1]))
print(f"invocation {r['metadata'].get('invocation_id')}  generated {r['metadata'].get('generated_at')}")
for n in sorted(r["results"], key=lambda n: (n["status"], n["unique_id"])):
    print(f"{n['status']:<8} {n.get('execution_time', 0):>8.1f}s  failures={n.get('failures')}  "
          f"{n['unique_id']}  {(n.get('message') or '')[:160]}")
PY

tar -czf "$OUT" -C "$WORK" .
rm -rf "$WORK"
echo "written: $OUT"
cat <<EOF
Download it (WinSCP, or: scp opc@<vm>:$(basename "$OUT") .) and hand it back.
EOF
