#!/usr/bin/env bash
set -euo pipefail

with_containers=false
for arg in "$@"; do
  case "$arg" in
    --with-containers)
      with_containers=true
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

python3 -B scripts/check_project_content.py
python3 -B -m unittest scripts.test_project_content
python3 -B -m unittest scripts.test_container_boundary

if [[ "$with_containers" == true ]]; then
  echo "[1/3] Running Maven unit tests, integration tests, Checkstyle, and SpotBugs..."
  mvn -B verify checkstyle:check spotbugs:check
else
  echo "[1/3] Running Maven unit tests, IT compile check, Checkstyle, and SpotBugs..."
  mvn -B test checkstyle:check spotbugs:check
fi

echo "[2/3] Running formal TLA+ verification..."
bash "$repo_root/scripts/verify-tla.sh"

echo "[3/3] Checking benchmark accounting, frontend types and build..."
python3 -B -m unittest discover -s perf/experiments
python3 -B -m unittest discover -s perf -p test_verify.py
python3 -B -m unittest scripts.test_refund_coupon_recovery scripts.test_refund_coupon_registry
python3 -B -m unittest scripts.test_check_diff_coverage scripts.test_check_tla_models scripts.test_verify_changed
python3 -B -m unittest discover -s .github/scripts -p test_high_risk_gate.py
python3 -B sql/migration-v7-test.py
python3 -B sql/migration-v8-test.py
python3 -B sql/migration-v10-test.py
python3 -B sql/migration-v11-test.py
python3 -B sql/migration-v12-test.py
if command -v pwsh >/dev/null 2>&1; then
  pwsh -NoProfile -File "$repo_root/perf/shards/verify-reconciliation-flyway-report.test.ps1"
else
  echo "PowerShell is unavailable locally. The Ubuntu CI job runs the Flyway report contract."
fi
node --test perf/chain/*.test.cjs
cd "$repo_root/web"
if [[ ! -d node_modules ]]; then
  npm ci
fi
npm run build

echo "All local verification gates passed."
