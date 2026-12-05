"""Small CLI over the HTTP API.

    python scripts/cli.py create --tenant alice [--llm real] [--approval required|auto|none] [--key K] [--deadline 600]
    python scripts/cli.py status <job_id>
    python scripts/cli.py history <job_id>
    python scripts/cli.py approve <job_id> [--event-id E]      # uses the job's current approval_id
    python scripts/cli.py reject <job_id> --comment "..."
    python scripts/cli.py cancel <job_id> [--event-id E]
    python scripts/cli.py event <job_id> <event_id> <type> '<json payload>'
    python scripts/cli.py stats
"""
from __future__ import annotations

import argparse
import json
import os

import httpx

API = os.environ.get("HARNESS_API", "http://127.0.0.1:8080")


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create")
    c.add_argument("--tenant", required=True)
    c.add_argument("--key")
    c.add_argument("--topic", default="Q3 operations review: what went wrong, why, and what to do in Q4")
    c.add_argument("--collection", default="q3-ops")
    c.add_argument("--llm", default="sim", choices=["sim", "real"])
    c.add_argument("--approval", default="required", choices=["required", "auto", "none"])
    c.add_argument("--deadline", type=float)
    c.add_argument("--priority", type=int, default=5)
    for n in ("status", "history"):
        sub.add_parser(n).add_argument("job_id")
    for n in ("approve", "reject", "cancel"):
        p = sub.add_parser(n)
        p.add_argument("job_id")
        p.add_argument("--event-id")
        p.add_argument("--comment")
    e = sub.add_parser("event")
    e.add_argument("job_id")
    e.add_argument("event_id")
    e.add_argument("type")
    e.add_argument("payload", nargs="?", default="{}")
    sub.add_parser("stats")
    a = ap.parse_args()
    h = httpx.Client(base_url=API, trust_env=False, timeout=30)

    if a.cmd == "create":
        body = {"tenant_id": a.tenant, "idempotency_key": a.key, "topic": a.topic, "collection": a.collection,
                "llm": a.llm, "approval": a.approval, "deadline_s": a.deadline, "priority": a.priority}
        r = h.post("/jobs", json=body)
    elif a.cmd == "status":
        r = h.get(f"/jobs/{a.job_id}")
    elif a.cmd == "history":
        r = h.get(f"/jobs/{a.job_id}/history")
    elif a.cmd in ("approve", "reject"):
        j = h.get(f"/jobs/{a.job_id}").json()
        aid = (j.get("approval_request") or {}).get("approval_id")
        if not aid:
            raise SystemExit(f"job is {j['status']}, no pending approval")
        r = h.post(f"/jobs/{a.job_id}/{a.cmd}", json={"approval_id": aid, "event_id": a.event_id, "comment": a.comment})
    elif a.cmd == "cancel":
        r = h.post(f"/jobs/{a.job_id}/cancel", json={"event_id": a.event_id})
    elif a.cmd == "event":
        r = h.post(f"/jobs/{a.job_id}/events", json={"event_id": a.event_id, "type": a.type,
                                                     "payload": json.loads(a.payload)})
    else:
        r = h.get("/stats")
    print(r.status_code, json.dumps(r.json(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
