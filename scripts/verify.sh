#!/usr/bin/env bash
# From a fresh clone: start the database, install dependencies, then run the tests and check the saved
# measurements, grouped like the grading table. No API key or VPN needed.
#
#   bash scripts/verify.sh                     everything (about 4 min)
#   bash scripts/verify.sh recovery            one area: recovery | lifecycle | scheduling | reproducibility
#   bash scripts/verify.sh recovery --live     also repeat that area's experiment now, into runs/live/
#                                              (recovery 2 min, lifecycle 6 min, scheduling 12 min)
set -euo pipefail
cd "$(dirname "$0")/.."
AREA=${1:-all}; LIVE=${2:-}
case "$AREA" in all|recovery|lifecycle|scheduling|reproducibility) ;; *) sed -n '2,9p' "$0"; exit 2 ;; esac
PY=.venv/bin/python; export PYTHONPATH=.

docker compose version >/dev/null 2>&1 || { echo "Docker with the compose plugin is needed."; exit 2; }
docker info >/dev/null 2>&1 || { echo "Docker is installed, but this user cannot reach it. Is it running?"; exit 2; }
[ -x $PY ] || command -v python3.12 >/dev/null || { echo "Python 3.12 is needed (python3.12 and its venv module)."; exit 2; }

docker compose up -d
[ -x $PY ] || python3.12 -m venv .venv
$PY -c "import asyncpg, dotenv, fastapi, httpx, matplotlib, pytest, uvicorn" 2>/dev/null || .venv/bin/pip install -q -r requirements.txt
for _ in $(seq 60); do docker compose exec -T postgres pg_isready -q -U harness && break; sleep 1; done

STATUS=0
for a in $([ "$AREA" = all ] && echo recovery lifecycle scheduling reproducibility || echo "$AREA"); do
  if [ "$a" != reproducibility ]; then
    echo; echo "=== $a: automated tests"; $PY -m pytest -v --no-header -m "$a" tests || STATUS=1
    if [ "$LIVE" = --live ]; then
      echo; echo "=== $a: repeating the experiment now"; export RESULTS_DIR=runs/live
      case $a in
        recovery)   $PY experiments/part1_recovery.py 1 ;;
        lifecycle)  $PY experiments/part2_lifecycle.py 10 ;;
        scheduling) $PY experiments/part3_load.py all 101 ;;
      esac
      $PY experiments/check_results.py "$a" || STATUS=1
      unset RESULTS_DIR
    fi
  fi
  echo; echo "=== $a: saved measurements"; $PY experiments/check_results.py "$a" || STATUS=1
done
exit $STATUS
