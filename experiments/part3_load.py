"""Part 3 - backpressure and fair scheduling under load. Simulated LLM/tools.

Workload (identical for every policy; arrival stream is a function of the seed only):
  tenants  A (heavy), B, C, D          classes  short (~1 s of work, longest step 0.3 s)
                                                long  (~9.5 s of work, longest step 5 s)
  phase    duration  arrival rate (jobs/s)               long share
  steady   90 s      A 0.30, B/C/D 0.12 each  (0.66/s, ~60 % of capacity)   30 %
  burst    40 s      A 2.40, B/C/D 0.25 each  (3.15/s, ~280 % of capacity)  30 %
  recovery 60 s      A 0.10, B/C/D 0.12 each  (0.46/s)                     30 %
  10 % of jobs require approval; the load generator approves them 3 s after the request.
Resources: 2 worker processes x 4 slots, MAX_ACTIVE_STEPS=4 (global), MAX_ACTIVE_PER_TENANT=2 (fair),
           MAX_QUEUED=60, MAX_QUEUED_PER_TENANT=40, deadlines short 60 s / long 180 s.

    PYTHONPATH=. .venv/bin/python experiments/part3_load.py fair 101
    PYTHONPATH=. .venv/bin/python experiments/part3_load.py all        # 3 policies x seeds 101..106 (~65 min)
    PYTHONPATH=. .venv/bin/python experiments/part3_load.py policy fair_wc 101 102 103   # one policy, chosen seeds
"""
from __future__ import annotations

import asyncio
import random
import sys
import time
import uuid

import httpx

from experiments.common import RESULTS, environment, q, save
from harness import db
from harness.devstack import Stack, reset_db

PHASES = [("steady", 90, {"A": 0.30, "B": 0.12, "C": 0.12, "D": 0.12}),
          ("burst", 40, {"A": 2.40, "B": 0.25, "C": 0.25, "D": 0.25}),
          ("recovery", 60, {"A": 0.10, "B": 0.12, "C": 0.12, "D": 0.12})]
LONG_SHARE = 0.3
APPROVAL_SHARE = 0.1
CLASSES = {
    "short": {"sim": {"llm_delay_s": 0.1, "tool_delay_s": 0.05, "draft_delay_s": 0.3, "jitter": 0.2}, "deadline_s": 60},
    "long": {"sim": {"llm_delay_s": 1.0, "tool_delay_s": 0.5, "draft_delay_s": 5.0, "jitter": 0.2}, "deadline_s": 180},
}
ENV = {"MAX_ACTIVE_STEPS": "4", "MAX_ACTIVE_PER_TENANT": "2", "MAX_QUEUED": "60", "MAX_QUEUED_PER_TENANT": "40",
       "WORKER_SLOTS": "4", "LEASE_TTL_S": "5", "POLL_INTERVAL_S": "0.2"}
DRAIN_TIMEOUT_S = 300


def arrivals(seed: int) -> list[dict]:
    """Poisson arrivals per tenant and phase, deterministic in the seed."""
    rng = random.Random(seed)
    out, t0 = [], 0.0
    for phase, dur, rates in PHASES:
        for tenant, rate in rates.items():
            t = t0
            while True:
                t += rng.expovariate(rate)
                if t >= t0 + dur:
                    break
                out.append({"t": t, "phase": phase, "tenant": tenant,
                            "cls": "long" if rng.random() < LONG_SHARE else "short",
                            "approval": rng.random() < APPROVAL_SHARE})
        t0 += dur
    out.sort(key=lambda a: a["t"])
    for i, a in enumerate(out):
        a["i"] = i
    return out


async def sampler(stop: asyncio.Event, samples: list, t0: float) -> None:
    conn = await db.connect()
    try:
        while not stop.is_set():
            r = await conn.fetchrow(
                """SELECT count(*) FILTER (WHERE status='QUEUED') queued,
                          count(*) FILTER (WHERE status='RUNNING') running,
                          count(*) FILTER (WHERE status='WAITING_EVENT') waiting,
                          extract(epoch FROM clock_timestamp() - min(created_at) FILTER (WHERE status='QUEUED' AND first_started_at IS NULL)) oldest_unstarted_age,
                          extract(epoch FROM clock_timestamp() - min(queued_at) FILTER (WHERE status='QUEUED' AND ready_at <= clock_timestamp())) oldest_queued_wait
                   FROM jobs""")
            per = await conn.fetch("SELECT tenant_id, count(*) n FROM jobs WHERE status='RUNNING' GROUP BY 1")
            perq = await conn.fetch("SELECT tenant_id, count(*) n FROM jobs WHERE status='QUEUED' GROUP BY 1")
            samples.append({"t": time.time() - t0, **{k: (float(v) if v is not None else None) for k, v in dict(r).items()},
                            "running_by_tenant": {x["tenant_id"]: x["n"] for x in per},
                            "queued_by_tenant": {x["tenant_id"]: x["n"] for x in perq}})
            await asyncio.sleep(0.5)
    finally:
        await conn.close()


async def approver(stop: asyncio.Event, api: str) -> None:
    conn = await db.connect()
    async with httpx.AsyncClient(base_url=api, trust_env=False, timeout=10) as c:
        try:
            while not stop.is_set():
                rows = await conn.fetch("""SELECT job_id, approval_id FROM jobs WHERE status='WAITING_EVENT'
                                           AND approval_requested_at < clock_timestamp() - interval '3 seconds'""")
                for r in rows:
                    await c.post(f"/jobs/{r['job_id']}/approve", json={"approval_id": str(r["approval_id"])})
                await asyncio.sleep(0.25)
        finally:
            await conn.close()


async def drive(api: str, seed: int, policy: str) -> dict:
    arr = arrivals(seed)
    subs: list[dict] = []
    samples: list[dict] = []
    stop = asyncio.Event()
    t0 = time.time()
    bg = [asyncio.create_task(sampler(stop, samples, t0)), asyncio.create_task(approver(stop, api))]
    async with httpx.AsyncClient(base_url=api, trust_env=False, timeout=30) as c:
        async def submit(a):
            await asyncio.sleep(max(0.0, t0 + a["t"] - time.time()))
            body = {"tenant_id": a["tenant"], "idempotency_key": f"{seed}-{a['i']}", "job_class": a["cls"],
                    "approval": "required" if a["approval"] else "none", "max_docs": 1,
                    "sim": dict(CLASSES[a["cls"]]["sim"], seed=seed * 100000 + a["i"]),
                    "deadline_s": CLASSES[a["cls"]]["deadline_s"]}
            ts = time.time() - t0
            r = await c.post("/jobs", json=body)
            subs.append({**a, "submitted_s": ts, "http": r.status_code, "job_id": r.json().get("job_id"),
                         "error": r.json().get("error")})
        await asyncio.gather(*(submit(a) for a in arr))
    load_end = time.time() - t0
    # drain
    conn = await db.connect()
    while time.time() - t0 < load_end + DRAIN_TIMEOUT_S:
        n = await conn.fetchval("SELECT count(*) FROM jobs WHERE status IN ('QUEUED','RUNNING','WAITING_EVENT')")
        if n == 0:
            break
        await asyncio.sleep(0.5)
    await conn.close()
    stop.set()
    await asyncio.gather(*bg)
    return {"t0_wall": t0, "load_end_s": load_end, "drained_s": time.time() - t0, "submissions": subs,
            "samples": samples}


def collect(t0_wall: float) -> dict:
    jobs = q("""SELECT j.job_id, j.tenant_id, j.job_class, j.status, j.terminal_reason, j.created_at, j.first_started_at,
                       j.finished_at, j.params->>'approval' AS approval,
                       extract(epoch FROM j.created_at) AS created_epoch,
                       extract(epoch FROM j.finished_at - j.created_at) AS e2e_s,
                       extract(epoch FROM j.first_started_at - j.created_at) AS first_wait_s,
                       (SELECT coalesce(sum(extract(epoch FROM s.started_at - s.ready_at)),0) FROM step_runs s
                          WHERE s.job_id = j.job_id) AS queue_wait_s,
                       (SELECT coalesce(sum(extract(epoch FROM s.finished_at - s.started_at)),0) FROM step_runs s
                          WHERE s.job_id = j.job_id AND s.finished_at IS NOT NULL) AS service_s,
                       (SELECT extract(epoch FROM max(t.at) - min(t.at)) FROM transitions t WHERE t.job_id=j.job_id
                          AND (t.from_status='WAITING_EVENT' OR t.to_status='WAITING_EVENT')) AS approval_wait_s
                FROM jobs j""")
    runs = q("""SELECT tenant_id, job_class, step_name, status,
                       extract(epoch FROM started_at) - $1 AS start_s,
                       extract(epoch FROM finished_at) - $1 AS end_s,
                       extract(epoch FROM started_at - ready_at) AS wait_s
                FROM step_runs ORDER BY started_at""", t0_wall)
    adm = q("SELECT tenant_id, job_class, outcome, count(*) n FROM admissions GROUP BY 1,2,3")
    for j in jobs:
        j["created_s"] = float(j.pop("created_epoch")) - t0_wall
    return {"jobs": jobs, "step_runs": runs, "admissions": adm}


def run_one(policy: str, seed: int) -> dict:
    reset_db()
    env = dict(ENV, SCHED_POLICY=policy)
    with Stack(env=env, tag=f"p3-{policy}-{seed}") as st:
        st.start_pubsvc()
        st.start_api()
        st.start_worker("w1")
        st.start_worker("w2")
        for t in "ABCD":
            httpx.put(f"{st.api}/tenants/{t}", json={"weight": 1.0}, trust_env=False)
        res = asyncio.run(drive(st.api, seed, policy))
    res.update(collect(res["t0_wall"]))
    res.update({"policy": policy, "seed": seed, "env": env, "phases": PHASES, "classes": CLASSES,
                "environment": environment()})
    (RESULTS / "part3").mkdir(exist_ok=True)
    save(f"part3/{policy}_{seed}", res)
    return res


if __name__ == "__main__":
    if sys.argv[1] == "policy":           # part3_load.py policy fair_wc 101 102 103
        for seed in [int(x) for x in sys.argv[3:]]:
            print(f"=== {sys.argv[2]} seed={seed}", flush=True)
            run_one(sys.argv[2], seed)
    elif sys.argv[1] == "all":
        seeds = [int(s) for s in sys.argv[2:]] or [101, 102, 103, 104, 105, 106]
        for seed in seeds:
            for policy in ("fifo", "fair", "fair_wc"):
                print(f"=== {policy} seed={seed}", flush=True)
                run_one(policy, seed)
    else:
        run_one(sys.argv[1], int(sys.argv[2]))
