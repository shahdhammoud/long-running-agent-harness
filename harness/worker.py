"""Worker process: N executor slots + lease heartbeats + sweeper (lease expiry, deadlines)
+ event processor. Stateless: everything it needs is in PostgreSQL, so it can be killed at
any instant and restarted (or replaced by another worker).

Env:
  WORKER_ID       stable identity (a restart with the same id reclaims its leases immediately;
                  any other worker reclaims them after LEASE_TTL_S)
  FAULT_CRASH     test hook, e.g. after_commit:draft | before_commit:draft | during:draft:0.5
                  -> os._exit(137) at that point (simulated SIGKILL)
"""
from __future__ import annotations

import asyncio
import os
import signal
import socket
import time
import uuid

import asyncpg

from . import db, engine
from .config import settings
from .llm import PermanentError, TransientError
from .log import log, set_component
from .steps import STEPS, StepContext, reconcile_publish

set_component("worker")


class LeaseLost(Exception):
    pass


class Worker:
    def __init__(self) -> None:
        self.s = settings()
        self.worker_id = os.environ.get("WORKER_ID") or f"{socket.gethostname()}-{os.getpid()}"
        self.wake_jobs = asyncio.Event()
        self.wake_events = asyncio.Event()
        self.fault = os.environ.get("FAULT_CRASH", "")
        self.stopping = False
        self.running: dict[str, asyncio.Task] = {}   # job_id -> in-flight step task

    def _on_revoked(self, _conn, _pid, _channel, job_id: str) -> None:
        t = self.running.get(job_id)
        if t and not t.done():
            log("lease revoked by notification: aborting in-flight step", job_id=job_id, worker_id=self.worker_id)
            t.cancel("revoked")

    # ----------------------------------------------------------------- lifecycle
    async def run(self) -> None:
        self.pool = await db.connect_pool(2, self.s.worker_slots * 3 + 6)
        async with self.pool.acquire() as c:
            await db.init_schema(c)
            started = await c.fetchval("SELECT clock_timestamp()")
            await c.execute("""INSERT INTO workers (worker_id, pid, started_at) VALUES ($1,$2,$3)
                               ON CONFLICT (worker_id) DO UPDATE SET pid=$2, started_at=$3, ready_at=NULL""",
                            self.worker_id, os.getpid(), started)
            reclaimed = await engine.reclaim_own(c, self.worker_id)
            ready = await c.fetchval("UPDATE workers SET ready_at=clock_timestamp() WHERE worker_id=$1 RETURNING ready_at",
                                     self.worker_id)
            await c.execute("""INSERT INTO worker_incarnations (worker_id, pid, started_at, ready_at, reclaimed)
                               VALUES ($1,$2,$3,$4,$5)""", self.worker_id, os.getpid(), started, ready, reclaimed)
        self.listen_conn = await db.connect()
        await self.listen_conn.add_listener("jobs", lambda *_: self.wake_jobs.set())
        await self.listen_conn.add_listener("events", lambda *_: self.wake_events.set())
        await self.listen_conn.add_listener("revoked", self._on_revoked)
        log("worker ready", worker_id=self.worker_id, slots=self.s.worker_slots, policy=self.s.sched_policy,
            reclaimed=reclaimed, fault=self.fault or None)
        tasks = [asyncio.create_task(self.executor(i)) for i in range(self.s.worker_slots)]
        tasks += [asyncio.create_task(self.sweeper()), asyncio.create_task(self.event_loop())]
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        await stop.wait()
        log("worker stopping (graceful): in-flight steps are abandoned and will be re-leased", worker_id=self.worker_id)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _wait(self, ev: asyncio.Event) -> None:
        try:
            await asyncio.wait_for(ev.wait(), self.s.poll_interval_s)
        except asyncio.TimeoutError:
            pass
        ev.clear()

    def _crash(self, point: str, step: str) -> None:
        if self.fault and self.fault.split(":")[0] == point and self.fault.split(":")[1] == step:
            log(f"FAULT_CRASH {self.fault}: exiting abruptly", level="warn", worker_id=self.worker_id)
            os._exit(137)

    # ----------------------------------------------------------------- background loops
    async def sweeper(self) -> None:
        while True:
            try:
                async with self.pool.acquire() as c:
                    await engine.expire_leases(c, self.worker_id)
                    await engine.enforce_deadlines(c, self.worker_id)
                    await c.execute("UPDATE workers SET heartbeat_at=clock_timestamp() WHERE worker_id=$1", self.worker_id)
            except (asyncpg.PostgresError, OSError) as e:
                log("sweeper error", level="error", error=str(e))
            await asyncio.sleep(self.s.sweep_interval_s)

    async def event_loop(self) -> None:
        while True:
            try:
                async with self.pool.acquire() as c:
                    jobs = await c.fetch("""SELECT job_id, min(received_at) FROM events WHERE processed_at IS NULL
                                            GROUP BY job_id ORDER BY 2 LIMIT 50""")
                    for r in jobs:
                        await engine.process_job_events(c, r["job_id"], self.worker_id)
            except (asyncpg.PostgresError, OSError) as e:
                log("event loop error", level="error", error=str(e))
            await self._wait(self.wake_events)

    async def executor(self, slot: int) -> None:
        while True:
            try:
                async with self.pool.acquire() as c:
                    cl = await engine.claim(c, self.worker_id)
            except (asyncpg.PostgresError, OSError) as e:
                log("claim error", level="error", error=str(e))
                cl = None
            if cl is None:
                await self._wait(self.wake_jobs)
                continue
            try:
                await self.run_step(cl)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - never lose an executor slot; the lease will expire
                import traceback
                log("executor error", level="error", error=repr(e), tb=traceback.format_exc()[-1500:],
                    job_id=cl.job["job_id"])

    # ----------------------------------------------------------------- step execution
    async def heartbeat(self, cl: engine.Claim, task: asyncio.Task) -> None:
        last_ok = time.monotonic()
        while True:
            await asyncio.sleep(self.s.heartbeat_s)
            try:
                async with self.pool.acquire() as c:
                    ok = await c.fetchval(
                        """UPDATE jobs SET lease_expires_at = clock_timestamp() + make_interval(secs => $3)
                           WHERE job_id=$1 AND lease_token=$2 AND status='RUNNING' RETURNING 1""",
                        cl.job["job_id"], cl.token, self.s.lease_ttl_s)
            except Exception as e:  # noqa: BLE001 -- a DB hiccup must not silently end the heartbeat
                log("heartbeat error", level="warning", error=repr(e), job_id=cl.job["job_id"])
                if time.monotonic() - last_ok < self.s.lease_ttl_s:
                    continue          # keep retrying while the lease may still be ours
                ok = None             # could not renew for a full TTL: assume the lease is lost
            if not ok:
                task.cancel(LeaseLost.__name__)
                return
            last_ok = time.monotonic()

    async def run_step(self, cl: engine.Claim) -> None:
        j = cl.job
        step = j["next_step"]
        pol = self.s.policies[step]
        jid = str(j["job_id"])
        corr = dict(job_id=jid, tenant_id=j["tenant_id"], step=step, step_seq=j["step_seq"], attempt=j["attempt"],
                    worker_id=self.worker_id, lease=str(cl.token)[:8])
        log("step start", **corr)
        async with self.pool.acquire() as c:
            remaining = await c.fetchval("SELECT extract(epoch FROM $1 - clock_timestamp())", j["deadline_at"])
            tokens = j["tokens_in"] + j["tokens_out"]
        timeout = pol.timeout_s if j["commit_point"] else max(0.05, min(pol.timeout_s, float(remaining)))

        async def call(kind, name, backend, factory):
            async with self.pool.acquire() as c:
                cid = await c.fetchval(
                    """INSERT INTO calls (job_id, step_seq, step_name, attempt, kind, name, backend)
                       VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id""",
                    j["job_id"], j["step_seq"], step, j["attempt"], kind, name, backend)
            try:
                if self.fault.startswith(f"during:{step}:"):
                    async def _die():
                        await asyncio.sleep(float(self.fault.split(":")[2]))
                        self._crash("during", step)
                    asyncio.create_task(_die())
                res = await factory()
            except asyncio.CancelledError:
                await asyncio.shield(self._finish_call(cid, "aborted", error="cancelled (timeout/lease lost)"))
                raise
            except PermanentError as e:
                await self._finish_call(cid, "permanent", error=str(e))
                raise
            except Exception as e:  # noqa: BLE001
                await self._finish_call(cid, "transient", error=str(e))
                raise
            if kind == "llm":
                text, tin, tout = res
                cost = (tin * self.s.llm_price_in + tout * self.s.llm_price_out) / 1e6 if backend == "real" else 0.0
                await self._finish_call(cid, "ok", tin, tout, cost)
                async with self.pool.acquire() as c:
                    await c.execute("""UPDATE jobs SET llm_calls=llm_calls+1, tokens_in=tokens_in+$2, tokens_out=tokens_out+$3
                                       WHERE job_id=$1 AND lease_token=$4 AND status='RUNNING'""",
                                    j["job_id"], tin, tout, cl.token)
                return text
            await self._finish_call(cid, "ok")
            async with self.pool.acquire() as c:
                await c.execute("""UPDATE jobs SET tool_calls=tool_calls+1
                                   WHERE job_id=$1 AND lease_token=$2 AND status='RUNNING'""", j["job_id"], cl.token)
            return res

        async def save_report(content: str, sha: str) -> None:
            async with self.pool.acquire() as c:
                # fenced like every other write: a stale lease holder cannot touch the report
                await c.execute("""INSERT INTO reports (job_id, content, sha256)
                                   SELECT $1,$2,$3 WHERE EXISTS (SELECT 1 FROM jobs WHERE job_id=$1 AND lease_token=$4
                                                                 AND status='RUNNING')
                                   ON CONFLICT (job_id) DO UPDATE SET content=$2, sha256=$3, saved_at=clock_timestamp()""",
                                j["job_id"], content, sha, cl.token)

        sc = StepContext(job_id=jid, tenant_id=j["tenant_id"], step_name=step, step_seq=j["step_seq"],
                         attempt=j["attempt"], params=j["params"], context=j["context"], tokens_used=tokens,
                         agent_steps=j["agent_steps"], call=call, save_report=save_report, timeout_s=timeout)
        t0 = time.monotonic()
        task = asyncio.create_task(STEPS[step](sc))
        self.running[jid] = task
        hb = asyncio.create_task(self.heartbeat(cl, task))
        err, permanent, outcome = None, False, None
        try:
            outcome = await asyncio.wait_for(asyncio.shield(task), timeout)
        except asyncio.TimeoutError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            err = f"timeout after {timeout:.1f}s"
        except asyncio.CancelledError:
            if task.cancelled() or task.done():
                # lease lost: job cancelled / timed out / re-leased elsewhere. Stop now.
                hb.cancel()
                await self._stopped(cl, corr, t0)
                return
            raise
        except PermanentError as e:
            err, permanent = str(e), True
        except Exception as e:  # noqa: BLE001  (TransientError + unexpected errors are retried, bounded)
            err = f"{type(e).__name__}: {e}"
        finally:
            hb.cancel()
            self.running.pop(jid, None)
        if task.cancelled() and err is None:
            await self._stopped(cl, corr, t0)
            return
        if (outcome is None and step == "publish" and not permanent and j["attempt"] >= pol.max_attempts
                and self.s.publish_idempotency):
            try:                             # within the lease: TTL 5 s, last heartbeat <= 1 s ago, lookup <= 2 s
                outcome = await reconcile_publish(sc)
                found = "found, job completes" if outcome else "not found"
            except Exception as e:  # noqa: BLE001
                found = f"outcome uncertain, lookup failed ({type(e).__name__})"
            log("publication lookup after last attempt", found=found, **corr)
            if outcome is None:
                err = f"{err}; publication lookup: {found}"
        elapsed = time.monotonic() - t0
        if outcome is not None:
            self._crash("before_commit", step)
            async with self.pool.acquire() as c:
                res = await engine.commit_step(c, cl, outcome, self.worker_id, elapsed)
            log("step committed", next=res, next_step=outcome.next_step, elapsed_s=round(elapsed, 3), **corr)
            self._crash("after_commit", step)
        else:
            async with self.pool.acquire() as c:
                res = await engine.fail_step(c, cl, err, permanent, self.worker_id, elapsed)
            log("step failed", level="warn", error=err, permanent=permanent, result=res,
                elapsed_s=round(elapsed, 3), **corr)

    async def _stopped(self, cl, corr, t0) -> None:
        async with self.pool.acquire() as c:
            await c.execute("""UPDATE step_runs SET finished_at = clock_timestamp(),
                                   status = CASE WHEN status='running' THEN 'aborted' ELSE status END,
                                   error = COALESCE(error, 'lease lost')
                               WHERE id=$1""", cl.step_run_id)
        log("step aborted: lease lost (cancelled / timed out / re-leased)", level="warn",
            elapsed_s=round(time.monotonic() - t0, 3), **corr)

    async def _finish_call(self, cid, outcome, tin=0, tout=0, cost=0.0, error=None) -> None:
        async with self.pool.acquire() as c:
            await c.execute("""UPDATE calls SET finished_at=clock_timestamp(), outcome=$2, tokens_in=$3, tokens_out=$4,
                                   cost_usd=$5, error=$6 WHERE id=$1""", cid, outcome, tin, tout, cost, error)


def main() -> None:
    asyncio.run(Worker().run())


if __name__ == "__main__":
    main()
