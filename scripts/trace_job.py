"""Correlated timeline of one job across all components' JSON logs (api, workers, pubsvc).

    PYTHONPATH=. .venv/bin/python scripts/trace_job.py <job_id> [log-glob]

Each line shows: time, component, worker, step#seq, attempt, event_id, message (+ selected details).
"""
from __future__ import annotations

import glob
import json
import sys

from harness.devstack import LOGS


def main() -> None:
    job = sys.argv[1]
    pattern = sys.argv[2] if len(sys.argv) > 2 else str(LOGS / "*.log")
    recs = []
    for f in glob.glob(pattern):
        for line in open(f, errors="ignore"):
            if job not in line or not line.startswith("{"):
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            if r.get("job_id") == job:
                recs.append(r)
    recs.sort(key=lambda r: r["ts"])
    for r in recs:
        step = f"{r['step']}#{r.get('step_seq', '')}" if r.get("step") else ""
        extra = {k: r[k] for k in ("next_step", "error", "reason", "outcome", "type", "detail", "delay_s",
                                   "elapsed_s", "publication_id", "approval_id", "idem") if k in r}
        print(f"{r['ts'][11:23]} {r['component']:7} {r.get('worker_id', ''):4} {step:18} "
              f"att={r.get('attempt', ''):<2} ev={r.get('event_id', '') or '':14} {r['msg']}"
              + (f"  {extra}" if extra else ""))


if __name__ == "__main__":
    main()
