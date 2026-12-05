#!/usr/bin/env bash
# End-to-end CLI demo (simulated LLM): create (twice, same key), status, duplicate approval, cancel after success.
# Expects a running stack (python -m harness.devstack up). HARNESS_API overrides the default http://127.0.0.1:8080.
set -euo pipefail
CLI=".venv/bin/python scripts/cli.py"
KEY="demo-$(date +%s)"
echo '$ cli create --tenant alice --approval required --key '"$KEY"
OUT=$($CLI create --tenant alice --approval required --key "$KEY"); echo "$OUT"
JOB=$(echo "$OUT" | sed -n 's/.*"job_id": "\(.*\)".*/\1/p')
echo '$ cli create (same key again -> same job, created=false)'; $CLI create --tenant alice --approval required --key "$KEY"
for i in $(seq 1 100); do $CLI status "$JOB" | grep -q '"status": "WAITING_EVENT"' && break; sleep 0.1; done
echo '$ cli status (waiting for approval)'; $CLI status "$JOB" | grep -E '^[0-9]|"status"|"approval_id"|"draft_version"|"deadline_at"'
echo '$ cli approve --event-id approve-1'; $CLI approve "$JOB" --event-id approve-1
echo '$ cli event (same event_id redelivered -> duplicate)'
AID=$(.venv/bin/python - "$JOB" <<'PY'
import sys, httpx, os
print(httpx.get(f"{os.environ.get('HARNESS_API','http://127.0.0.1:8080')}/jobs/{sys.argv[1]}/history", trust_env=False).json()["events"][0]["payload"]["approval_id"])
PY
)
$CLI event "$JOB" approve-1 approval.granted "{\"approval_id\": \"$AID\"}"
for i in $(seq 1 100); do $CLI status "$JOB" | grep -q '"status": "SUCCEEDED"' && break; sleep 0.1; done
echo '$ cli status (done)'; $CLI status "$JOB" | grep -E '^[0-9]|"status"|"terminal_reason"|"publication_id"|"replayed"'
echo '$ cli cancel (after success -> ignored, state unchanged)'; $CLI cancel "$JOB" --event-id late-cancel
sleep 0.5; $CLI status "$JOB" | grep -E '"status"'
echo '$ cli stats'; $CLI stats
