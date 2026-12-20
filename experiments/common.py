"""Helpers shared by experiment scripts."""
from __future__ import annotations

import asyncio
import json
import os
import platform
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import numpy as np

from harness import db
from harness.config import ROOT, settings

RESULTS = ROOT / os.environ.get("RESULTS_DIR", "results")
RESULTS.mkdir(parents=True, exist_ok=True)


def client(st) -> httpx.Client:
    return httpx.Client(base_url=st.api, trust_env=False, timeout=30)


def wait_status(c: httpx.Client, job_id: str, statuses, timeout: float = 120, poll: float = 0.05) -> dict:
    statuses = (statuses,) if isinstance(statuses, str) else tuple(statuses)
    end = time.time() + timeout
    while time.time() < end:
        j = c.get(f"/jobs/{job_id}").json()
        if j["status"] in statuses:
            return j
        time.sleep(poll)
    raise TimeoutError(f"job {job_id} did not reach {statuses}; last={j['status']} step={j.get('next_step')}")


def wait_until(pred, timeout: float = 60, poll: float = 0.02):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(poll)
    raise TimeoutError("condition not met")


def q(sql: str, *args):
    """Run one query synchronously and return list[dict]."""
    async def _q():
        c = await db.connect()
        try:
            return [dict(r) for r in await c.fetch(sql, *args)]
        finally:
            await c.close()
    return asyncio.run(_q())


def jsonable(o):
    if isinstance(o, dict):
        return {k: jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [jsonable(v) for v in o]
    if hasattr(o, "isoformat"):
        return o.isoformat()
    if isinstance(o, (int, float, str, bool)) or o is None:
        return o
    return str(o)


def save(name: str, data) -> Path:
    p = RESULTS / f"{name}.json"
    p.write_text(json.dumps(jsonable(data), indent=2, ensure_ascii=False))
    print(f"saved {p}")
    return p


def pct(xs, p):
    return float(np.percentile(xs, p)) if len(xs) else None


def environment() -> dict:
    def sh(cmd):
        try:
            return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=10).stdout.strip()
        except Exception:  # noqa: BLE001
            return None
    s = settings()
    return {
        "date": datetime.now(timezone.utc).isoformat(),
        "host": platform.node(), "os": platform.platform(), "python": platform.python_version(),
        "cpu": sh("lscpu | grep 'Model name' | sed 's/.*: *//'"), "cores": sh("nproc"),
        "mem": sh("free -h | awk '/Mem/{print $2}'"),
        "postgres": sh("docker compose exec -T postgres postgres --version"),
        "lease_ttl_s": s.lease_ttl_s, "heartbeat_s": s.heartbeat_s, "sweep_interval_s": s.sweep_interval_s,
        "git_commit": sh("git rev-parse --short HEAD"), "git_dirty": bool(sh("git status --porcelain -- harness experiments data")),
        "llm_model": s.llm_model, "llm_base_url": s.llm_base_url,
    }


def job_calls(job_id: str) -> dict:
    """Per-job call accounting: totals, repeats (same step_seq executed > once), uncertain outcomes."""
    rows = q("SELECT * FROM calls WHERE job_id=$1 ORDER BY id", __import__("uuid").UUID(job_id))
    by = {}
    for r in rows:
        by.setdefault((r["step_seq"], r["kind"], r["name"]), []).append(r)
    repeated = {"llm": 0, "tool": 0, "publish": 0}
    for (seq, kind, name), rs in by.items():
        repeated[kind] += len(rs) - 1
    def tot(f, kind=None):
        return sum(r[f] for r in rows if kind is None or r["kind"] == kind)
    return {
        "calls": {k: sum(1 for r in rows if r["kind"] == k) for k in ("llm", "tool", "publish")},
        "repeated_calls": repeated,
        "outcomes": {o: sum(1 for r in rows if r["outcome"] == o) for o in {r["outcome"] for r in rows}},
        "tokens_in": tot("tokens_in"), "tokens_out": tot("tokens_out"), "cost_usd": tot("cost_usd"),
        # Extra tokens caused by repetition. A call whose outcome is uncertain/aborted never reported
        # usage, so it is estimated with the usage of the attempt that finally succeeded (upper bound).
        # Calls that ended with an error response (transient/permanent) are counted with 0 tokens.
        "extra_tokens_est": sum(
            (r["tokens_in"] + r["tokens_out"]) if r["outcome"] == "ok"
            else (rs[-1]["tokens_in"] + rs[-1]["tokens_out"]) if r["outcome"] in ("uncertain", "aborted", None)
            else 0
            for rs in by.values() for r in rs[:-1]),
        "raw": [{k: r[k] for k in ("step_seq", "step_name", "attempt", "kind", "name", "backend", "outcome",
                                   "tokens_in", "tokens_out", "started_at", "finished_at")} for r in rows],
    }
