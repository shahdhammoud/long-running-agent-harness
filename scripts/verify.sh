#!/usr/bin/env bash
# One command from a fresh clone: database, dependencies, all automated tests. No API key or VPN needed.
#     bash scripts/verify.sh
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d
[ -x .venv/bin/python ] || python3.12 -m venv .venv
.venv/bin/python -c "import asyncpg, fastapi, matplotlib, pytest, uvicorn" 2>/dev/null || .venv/bin/pip install -q -r requirements.txt
for _ in $(seq 60); do docker compose exec -T postgres pg_isready -q -U harness && break; sleep 1; done
PYTHONPATH=. .venv/bin/python -m pytest -v tests
