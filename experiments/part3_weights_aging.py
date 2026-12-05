"""Part 3 supplements (simulated):

(a) weights: three permanently backlogged tenants with weights 3:2:1 (per-tenant cap raised to the
    global limit so only the weights decide). Measures each tenant's share of step-seconds while all
    three are backlogged, vs the configured share 50/33/17 %. Repeated with equal weights as control.
(b) aging: one tenant, one execution slot, a priority-0 job submitted first, then a continuous
    overload stream of priority-9 jobs. With aging (+1 priority per 2 s of age) the low-priority job
    must start once it is ~18 s older than competing jobs; without aging (AGING=1e9) it starves until
    the stream ends.

    PYTHONPATH=. .venv/bin/python experiments/part3_weights_aging.py
"""
from __future__ import annotations

import time
import uuid

import httpx

from experiments.common import environment, q, save, wait_until
from harness.devstack import Stack, reset_db

SIM = {"llm_delay_s": 0.15, "draft_delay_s": 0.3, "tool_delay_s": 0.05, "jitter": 0.2}


def body(tenant, priority=5, seed=0):
    return {"tenant_id": tenant, "idempotency_key": str(uuid.uuid4()), "approval": "none", "max_docs": 1,
            "deadline_s": 600, "priority": priority, "sim": dict(SIM, seed=seed)}


def weights_run(weights: dict, label: str) -> dict:
    reset_db()
    env = {"SCHED_POLICY": "fair", "MAX_ACTIVE_STEPS": "4", "MAX_ACTIVE_PER_TENANT": "4", "MAX_QUEUED": "1000",
           "MAX_QUEUED_PER_TENANT": "1000", "WORKER_SLOTS": "4"}
    with Stack(env=env, tag=f"p3w-{label}") as st:
        st.start_pubsvc()
        st.start_api()
        c = httpx.Client(base_url=st.api, trust_env=False, timeout=30)
        for t, w in weights.items():
            c.put(f"/tenants/{t}", json={"weight": w})
        for i in range(40):                       # interleaved submission: arrival order is not the cause
            for t in weights:
                c.post("/jobs", json=body(t, seed=i))
        st.start_worker("w1")
        st.start_worker("w2")
        # all three backlogged until the first tenant runs out of queued work
        end = wait_until(lambda: q("""SELECT clock_timestamp() t FROM tenants tt WHERE NOT EXISTS
               (SELECT 1 FROM jobs j WHERE j.tenant_id=tt.tenant_id AND j.status='QUEUED') LIMIT 1"""), timeout=300)[0]["t"]
        start = q("SELECT min(started_at) t FROM step_runs")[0]["t"]
    rows = q("""SELECT tenant_id, sum(extract(epoch FROM LEAST(finished_at,$1) - GREATEST(started_at,$2))) s
                FROM step_runs WHERE finished_at > $2 AND started_at < $1 GROUP BY 1""", end, start)
    tot = sum(float(r["s"]) for r in rows)
    wsum = sum(weights.values())
    return {"label": label, "weights": weights, "window_s": (end - start).total_seconds(),
            "share_pct": {r["tenant_id"]: 100 * float(r["s"]) / tot for r in rows},
            "configured_pct": {t: 100 * w / wsum for t, w in weights.items()},
            "steps_in_window": q("SELECT tenant_id, count(*) n FROM step_runs WHERE started_at < $1 GROUP BY 1", end)}


def aging_run(aging_s: float, label: str, stream_s: float = 40, gap_s: float = 0.5) -> dict:
    reset_db()
    env = {"SCHED_POLICY": "fair", "MAX_ACTIVE_STEPS": "1", "MAX_ACTIVE_PER_TENANT": "1", "MAX_QUEUED": "1000",
           "MAX_QUEUED_PER_TENANT": "1000", "AGING_S_PER_PRIORITY": str(aging_s), "WORKER_SLOTS": "1"}
    with Stack(env=env, tag=f"p3a-{label}") as st:
        st.start_pubsvc()
        st.start_api()
        st.start_worker("w1")
        c = httpx.Client(base_url=st.api, trust_env=False, timeout=30)
        low = c.post("/jobs", json=body("solo", priority=0)).json()["job_id"]
        t0 = time.time()
        i = 0
        while time.time() - t0 < stream_s:
            c.post("/jobs", json=body("solo", priority=9, seed=i))
            i += 1
            time.sleep(gap_s)
        stream_end = q("SELECT clock_timestamp() t")[0]["t"]
        wait_until(lambda: q("SELECT 1 FROM jobs WHERE job_id=$1 AND status='SUCCEEDED'", uuid.UUID(low)), timeout=600)
        j = q("SELECT created_at, first_started_at, finished_at FROM jobs WHERE job_id=$1", uuid.UUID(low))[0]
        high_done_before = q("""SELECT count(*) n FROM jobs WHERE priority=9 AND status='SUCCEEDED' AND finished_at < $1""",
                             j["finished_at"])[0]["n"]
    return {"label": label, "aging_s_per_priority": aging_s, "high_priority_jobs_submitted": i,
            "low_first_start_after_s": (j["first_started_at"] - j["created_at"]).total_seconds(),
            "low_completed_after_s": (j["finished_at"] - j["created_at"]).total_seconds(),
            "stream_ended_after_s": (stream_end - j["created_at"]).total_seconds(),
            "high_jobs_completed_before_low": high_done_before}


if __name__ == "__main__":
    out = {"environment": environment(), "sim": SIM,
           "weights": [weights_run({"W3": 3, "W2": 2, "W1": 1}, "w321"),
                       weights_run({"W3": 1, "W2": 1, "W1": 1}, "equal")],
           "aging": [aging_run(2.0, "aging_on"), aging_run(1e9, "aging_off")]}
    for r in out["weights"] + out["aging"]:
        print({k: v for k, v in r.items() if k != "steps_in_window"})
    save("part3_weights_aging", out)
