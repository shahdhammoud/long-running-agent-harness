"""Structured JSON logs. Every record carries the correlation fields that apply:
job_id, tenant_id, step, step_seq, attempt, event_id, worker_id, lease (token prefix)."""
from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone

_component = "harness"


def set_component(name: str) -> None:
    global _component
    _component = name


def log(msg: str, level: str = "info", **fields) -> None:
    rec = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "level": level,
        "component": _component,
        "msg": msg,
    }
    for k, v in fields.items():
        if v is None:
            continue
        rec[k] = str(v) if not isinstance(v, (int, float, bool, str, list, dict)) else v
    sys.stdout.write(json.dumps(rec, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def now_s() -> float:
    return time.monotonic()
