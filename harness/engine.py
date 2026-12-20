"""State machine and scheduling. Every function here is one PostgreSQL transaction that takes
the job's row lock (SELECT ... FOR UPDATE) before changing it, so all transitions of a job are
serialized and the first one to commit wins. Terminal states are absorbing (also enforced by
a trigger). Times are DB time (clock_timestamp()) so all processes share one clock.

Race-resolution rule (see README "Races"):
  1. Transitions are linearized by the job row lock; terminal states never change.
  2. Effective times: an external event takes effect at its durable receipt time (events.received_at),
     the deadline at deadline_at, a step completion at its commit time.
     -> an event received before the deadline is honoured even if processed after it;
     -> a cancel received before a step result is committed wins (the result is discarded);
     -> a step result committed after the deadline is discarded and the job is TIMED_OUT.
  3. Pending events of one job are applied in received_at order, and before any new step of
     that job is launched (a job with unprocessed events is not claimable).
  4. Commit point: once the publish step has been claimed, cancel and deadline no longer apply;
     publication is idempotent and finishes (SUCCEEDED) or exhausts its retries (FAILED).
"""
from __future__ import annotations

import hashlib
import json
import random
import uuid
from dataclasses import dataclass

import asyncpg

from .config import TERMINAL, settings
from .db import notify, transition
from .log import log

S = settings


# --------------------------------------------------------------------------- admission
@dataclass
class Admission:
    outcome: str          # accepted | duplicate | conflict | rejected_global_queue | rejected_tenant_queue | rejected_waiting_limit
    job_id: str | None = None
    status: str | None = None
    detail: str | None = None


def _canonical(req: dict) -> str:
    return hashlib.sha256(json.dumps(req, sort_keys=True, default=str).encode()).hexdigest()


async def ensure_tenant(conn, tenant_id: str, weight: float | None = None, max_active=None, max_queued=None):
    await conn.execute(
        """INSERT INTO tenants (tenant_id, weight, max_active, max_queued) VALUES ($1, COALESCE($2,1.0), $3, $4)
           ON CONFLICT (tenant_id) DO UPDATE SET
             weight = COALESCE($2, tenants.weight),
             max_active = COALESCE($3, tenants.max_active),
             max_queued = COALESCE($4, tenants.max_queued)""",
        tenant_id, weight, max_active, max_queued)


async def create_job(conn: asyncpg.Connection, req: dict) -> Admission:
    s = S()
    tenant = req["tenant_id"]
    key = req.get("idempotency_key")
    rhash = _canonical({k: v for k, v in req.items() if k != "idempotency_key"})
    await conn.execute("INSERT INTO tenants (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING", tenant)
    async with conn.transaction():
        # Serialize admission decisions (idempotency + queue limits) - cheap and exact.
        await conn.execute("SELECT pg_advisory_xact_lock(7002)")
        if key:
            ex = await conn.fetchrow("SELECT job_id, status, request_hash FROM jobs WHERE tenant_id=$1 AND idempotency_key=$2",
                                     tenant, key)
            if ex:
                outcome = "duplicate" if ex["request_hash"] == rhash else "conflict"
                await conn.execute("INSERT INTO admissions (tenant_id, idempotency_key, job_id, job_class, outcome) VALUES ($1,$2,$3,$4,$5)",
                                   tenant, key, ex["job_id"], req.get("job_class"), outcome)
                return Admission(outcome, str(ex["job_id"]), ex["status"],
                                 None if outcome == "duplicate" else "idempotency key reused with a different request")
        t = await conn.fetchrow("SELECT * FROM tenants WHERE tenant_id=$1", tenant)
        counts = await conn.fetchrow(
            """SELECT count(*) FILTER (WHERE status <> 'WAITING_EVENT') AS total,
                      count(*) FILTER (WHERE status <> 'WAITING_EVENT' AND tenant_id=$1) AS mine,
                      count(*) FILTER (WHERE status = 'WAITING_EVENT') AS waiting
               FROM jobs WHERE status IN ('QUEUED','RUNNING','WAITING_EVENT')""", tenant)
        reject = None
        if counts["total"] >= s.max_queued:
            reject = "rejected_global_queue"
        elif counts["mine"] >= (t["max_queued"] or s.max_queued_per_tenant):
            reject = "rejected_tenant_queue"
        elif counts["waiting"] >= s.max_waiting:
            reject = "rejected_waiting_limit"
        if reject:
            await conn.execute("INSERT INTO admissions (tenant_id, idempotency_key, job_class, outcome) VALUES ($1,$2,$3,$4)",
                               tenant, key, req.get("job_class"), reject)
            return Admission(reject, detail=f"queued={counts['total']} tenant_queued={counts['mine']} "
                                             f"waiting={counts['waiting']}")
        job_id = uuid.uuid4()
        params = {k: req[k] for k in ("topic", "collection", "approval", "llm", "sim", "faults", "max_docs") if k in req}
        params.setdefault("approval", "required")
        params.setdefault("llm", "sim")
        deadline_s = float(req.get("deadline_s") or s.default_deadline_s)
        priority = int(req.get("priority", s.default_priority))
        await floor_vtime(conn, tenant)
        row = await conn.fetchrow(
            """INSERT INTO jobs (job_id, tenant_id, idempotency_key, request_hash, status, priority, job_class, params,
                                 next_step, step_seq, attempt, ready_at, queued_at, created_at, deadline_at, updated_at)
               VALUES ($1,$2,$3,$4,'QUEUED',$5,$6,$7,'fetch_docs',0,0, clock_timestamp(), clock_timestamp(),
                       clock_timestamp(), clock_timestamp() + make_interval(secs => $8), clock_timestamp())
               RETURNING created_at, deadline_at""",
            job_id, tenant, key, rhash, priority, req.get("job_class", "default"), params, deadline_s)
        await transition(conn, job_id, None, "QUEUED", step="fetch_docs", reason="job accepted")
        await conn.execute("INSERT INTO admissions (tenant_id, idempotency_key, job_id, job_class, outcome) VALUES ($1,$2,$3,$4,'accepted')",
                           tenant, key, job_id, req.get("job_class"))
        await notify(conn, "jobs")
    log("job accepted", job_id=job_id, tenant_id=tenant, deadline_at=row["deadline_at"].isoformat(), priority=priority)
    return Admission("accepted", str(job_id), "QUEUED")


# --------------------------------------------------------------------------- claim / schedule
@dataclass
class Claim:
    job: dict
    token: uuid.UUID
    step_run_id: int
    charged_s: float


async def claim(conn: asyncpg.Connection, worker_id: str) -> Claim | None:
    s = S()
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(7003)")   # one scheduling decision at a time
        active = await conn.fetchval("SELECT count(*) FROM jobs WHERE status='RUNNING'")
        if active >= s.max_active_steps:
            return None
        if s.sched_policy == "fifo":
            # Baseline: one shared FIFO queue (by job creation), no per-tenant isolation.
            job = await conn.fetchrow(
                """SELECT * FROM jobs j WHERE status='QUEUED' AND ready_at <= clock_timestamp()
                     AND (deadline_at > clock_timestamp() OR commit_point)
                     AND NOT EXISTS (SELECT 1 FROM events e WHERE e.job_id=j.job_id AND e.processed_at IS NULL)
                   ORDER BY created_at, job_id LIMIT 1 FOR UPDATE SKIP LOCKED""")
        else:
            # Weighted fair: tenant with the smallest virtual time among tenants below their
            # concurrency cap; inside the tenant, priority with aging (+1 per AGING_S of age).
            # fair_wc (work-conserving): if every runnable job belongs to a tenant at its cap, a
            # tenant may borrow an idle slot above its cap (the cap only binds under contention).
            fair_sql = """WITH act AS (SELECT tenant_id, count(*) n FROM jobs WHERE status='RUNNING' GROUP BY tenant_id)
                   SELECT j.* FROM jobs j JOIN tenants t ON t.tenant_id=j.tenant_id
                   LEFT JOIN act a ON a.tenant_id=j.tenant_id
                   WHERE j.status='QUEUED' AND j.ready_at <= clock_timestamp()
                     AND (j.deadline_at > clock_timestamp() OR j.commit_point)
                     AND ($3 OR COALESCE(a.n,0) < COALESCE(t.max_active, $1))
                     AND COALESCE(t.max_active, 1) > 0
                     -- pending external events are applied before any new step is launched
                     AND NOT EXISTS (SELECT 1 FROM events e WHERE e.job_id=j.job_id AND e.processed_at IS NULL)
                   ORDER BY t.vtime, t.tenant_id,
                            j.priority + extract(epoch FROM clock_timestamp() - j.created_at) / $2 DESC,
                            j.created_at
                   LIMIT 1 FOR UPDATE OF j SKIP LOCKED"""
            job = await conn.fetchrow(fair_sql, s.max_active_per_tenant, s.aging_s_per_priority, False)
            if job is None and s.sched_policy == "fair_wc":
                job = await conn.fetchrow(fair_sql, s.max_active_per_tenant, s.aging_s_per_priority, True)
        if job is None:
            return None
        # Re-check under the row lock with a fresh snapshot: an event committed after the SELECT's
        # snapshot but before we got the lock would otherwise be missed (READ COMMITTED).
        if await conn.fetchval("SELECT 1 FROM events WHERE job_id=$1 AND processed_at IS NULL", job["job_id"]):
            return None
        token = uuid.uuid4()
        j = await conn.fetchrow(
            """UPDATE jobs SET status='RUNNING', lease_owner=$2, lease_token=$3,
                    lease_expires_at = clock_timestamp() + make_interval(secs => $4),
                    attempt = attempt + 1, first_started_at = COALESCE(first_started_at, clock_timestamp()),
                    commit_point = commit_point OR next_step = 'publish', updated_at = clock_timestamp()
               WHERE job_id=$1 RETURNING *""", job["job_id"], worker_id, token, s.lease_ttl_s)
        srid = await conn.fetchval(
            """INSERT INTO step_runs (job_id, tenant_id, job_class, step_seq, step_name, attempt, worker_id, lease_token,
                                      ready_at, started_at)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9, clock_timestamp()) RETURNING id""",
            j["job_id"], j["tenant_id"], j["job_class"], j["step_seq"], j["next_step"], j["attempt"], worker_id, token,
            job["ready_at"])
        await transition(conn, j["job_id"], "QUEUED", "RUNNING", step=j["next_step"], attempt=j["attempt"],
                         worker_id=worker_id, reason="step claimed")
        t = await conn.fetchrow(
            """UPDATE tenants SET vtime = vtime + ewma_step_s / weight WHERE tenant_id=$1
               RETURNING ewma_step_s""", j["tenant_id"])
    return Claim(dict(j), token, srid, float(t["ewma_step_s"]))


async def _charge(conn, claim: Claim, actual_s: float) -> None:
    # Correct the dispatch-time estimate with the measured service time.
    await conn.execute(
        """UPDATE tenants SET vtime = vtime + ($2::float8 - $3::float8) / weight,
                              ewma_step_s = 0.8 * ewma_step_s + 0.2 * $2::float8 WHERE tenant_id=$1""",
        claim.job["tenant_id"], actual_s, claim.charged_s)


async def _lock_owned(conn, claim: Claim):
    j = await conn.fetchrow("SELECT * FROM jobs WHERE job_id=$1 FOR UPDATE", claim.job["job_id"])
    owned = j["status"] == "RUNNING" and j["lease_token"] == claim.token
    return j, owned


async def _discard(conn, claim: Claim, why: str) -> None:
    await conn.execute(
        """UPDATE step_runs SET status = CASE WHEN status='running' THEN 'discarded' ELSE status END,
                                finished_at = COALESCE(finished_at, clock_timestamp()),
                                error = COALESCE(error, '') || $2 WHERE id=$1""", claim.step_run_id, why)


_CLEAR_LEASE = "lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL"


async def _apply_cancel_in_tx(conn, j, ev, worker_id=None) -> None:
    await conn.execute(f"""UPDATE jobs SET status='CANCELLED', {_CLEAR_LEASE}, finished_at=clock_timestamp(),
                           updated_at=clock_timestamp(), terminal_reason=$2 WHERE job_id=$1""",
                       j["job_id"], f"cancelled by event {ev['event_id']}")
    await conn.execute("UPDATE events SET processed_at=clock_timestamp(), outcome='applied', detail=$2 WHERE event_id=$1",
                       ev["event_id"], f"{j['status']} -> CANCELLED")
    await conn.execute("""UPDATE step_runs SET status='aborted', error='job cancelled'
                          WHERE job_id=$1 AND status='running'""", j["job_id"])
    await transition(conn, j["job_id"], j["status"], "CANCELLED", step=j["next_step"], attempt=j["attempt"],
                     event_id=ev["event_id"], worker_id=worker_id, reason="cancel event")
    if j["status"] == "RUNNING":
        await notify(conn, "revoked", str(j["job_id"]))   # worker aborts the in-flight step now


async def commit_step(conn: asyncpg.Connection, claim: Claim, outcome, worker_id: str, actual_s: float) -> str:
    """Atomically persist the step result, the new context and the next state."""
    jid = claim.job["job_id"]
    async with conn.transaction():
        j, owned = await _lock_owned(conn, claim)
        if not owned:
            await _discard(conn, claim, f"late result discarded: job is {j['status']}")
            return "discarded"
        await _charge(conn, claim, actual_s)
        # Rule 2: a cancel received before this commit wins.
        if not j["commit_point"]:
            ev = await conn.fetchrow("""SELECT * FROM events WHERE job_id=$1 AND processed_at IS NULL AND type='job.cancel'
                                        ORDER BY received_at LIMIT 1 FOR UPDATE""", jid)
            if ev:
                await _apply_cancel_in_tx(conn, j, ev, worker_id)
                await _discard(conn, claim, "result discarded: cancel received before commit")
                await notify(conn, "jobs")
                return "cancelled"
            late = await conn.fetchval("SELECT clock_timestamp() > $1", j["deadline_at"])
            if late:
                await _terminal(conn, j, "TIMED_OUT", "deadline passed before step result was committed", worker_id)
                await _discard(conn, claim, "result discarded: deadline passed")
                return "timed_out"
        await conn.execute(
            """INSERT INTO step_results (job_id, step_seq, step_name, result, attempt) VALUES ($1,$2,$3,$4,$5)
               ON CONFLICT DO NOTHING""", jid, j["step_seq"], j["next_step"], outcome.result, j["attempt"])
        await conn.execute("UPDATE step_runs SET status='succeeded', finished_at=clock_timestamp() WHERE id=$1",
                           claim.step_run_id)
        agent_inc = 1 if j["next_step"] == "agent_decide" else 0
        step = j["next_step"]
        if outcome.next == "step":
            await conn.execute(
                f"""UPDATE jobs SET status='QUEUED', {_CLEAR_LEASE}, next_step=$2, step_seq=step_seq+1, attempt=0,
                        context=$3, ready_at=clock_timestamp(), queued_at=clock_timestamp(), updated_at=clock_timestamp(),
                        agent_steps = agent_steps + $4 WHERE job_id=$1""", jid, outcome.next_step, outcome.context, agent_inc)
            await transition(conn, jid, "RUNNING", "QUEUED", step=step, attempt=j["attempt"], worker_id=worker_id,
                             reason=f"step done -> next {outcome.next_step}")
        elif outcome.next == "wait_approval":
            approval_id = uuid.uuid4()
            await conn.execute(
                f"""UPDATE jobs SET status='WAITING_EVENT', {_CLEAR_LEASE}, next_step=NULL, step_seq=step_seq+1, attempt=0,
                        context=$2, approval_id=$3, approval_requested_at=clock_timestamp(), updated_at=clock_timestamp()
                    WHERE job_id=$1""", jid, outcome.context, approval_id)
            await transition(conn, jid, "RUNNING", "WAITING_EVENT", step=step, attempt=j["attempt"], worker_id=worker_id,
                             reason=f"approval requested approval_id={approval_id}")
            log("approval requested", job_id=jid, approval_id=approval_id)
        elif outcome.next == "succeed":
            await conn.execute(
                f"""UPDATE jobs SET status='SUCCEEDED', {_CLEAR_LEASE}, next_step=NULL, context=$2,
                        finished_at=clock_timestamp(), updated_at=clock_timestamp(), terminal_reason=$3 WHERE job_id=$1""",
                jid, outcome.context, outcome.reason or "published")
            await transition(conn, jid, "RUNNING", "SUCCEEDED", step=step, attempt=j["attempt"], worker_id=worker_id,
                             reason=outcome.reason or "published")
        else:
            await _terminal(conn, j, "FAILED", outcome.reason or "agent failed", worker_id)
        await notify(conn, "jobs")
    return outcome.next


async def _terminal(conn, j, status: str, reason: str, worker_id=None, event_id=None) -> None:
    await conn.execute(f"""UPDATE jobs SET status=$2, {_CLEAR_LEASE}, finished_at=clock_timestamp(),
                           updated_at=clock_timestamp(), terminal_reason=$3 WHERE job_id=$1""",
                       j["job_id"], status, reason)
    await conn.execute("""UPDATE step_runs SET status='aborted', error=$2 WHERE job_id=$1 AND status='running'""",
                       j["job_id"], f"job {status}")
    await transition(conn, j["job_id"], j["status"], status, step=j["next_step"], attempt=j["attempt"],
                     worker_id=worker_id, event_id=event_id, reason=reason)
    if j["status"] == "RUNNING":
        await notify(conn, "revoked", str(j["job_id"]))
    log(f"job {status}", job_id=j["job_id"], step=j["next_step"], attempt=j["attempt"], reason=reason, event_id=event_id)


async def fail_step(conn: asyncpg.Connection, claim: Claim, error: str, permanent: bool, worker_id: str,
                    actual_s: float) -> str:
    s = S()
    async with conn.transaction():
        j, owned = await _lock_owned(conn, claim)
        if not owned:
            await _discard(conn, claim, f"failure ignored: job is {j['status']}")
            return "discarded"
        await _charge(conn, claim, actual_s)
        step, attempt = j["next_step"], j["attempt"]
        pol = s.policies[step]
        if permanent or attempt >= pol.max_attempts:
            await conn.execute("UPDATE step_runs SET status='failed', finished_at=clock_timestamp(), error=$2 WHERE id=$1",
                               claim.step_run_id, error)
            why = (f"step {step} failed permanently: {error}" if permanent else
                   f"step {step} exhausted {attempt}/{pol.max_attempts} attempts; last error: {error}")
            await _terminal(conn, j, "FAILED", why, worker_id)
            await notify(conn, "jobs")
            return "failed"
        delay = pol.backoff(attempt, random.random())
        await conn.execute("UPDATE step_runs SET status='retry', finished_at=clock_timestamp(), error=$2 WHERE id=$1",
                           claim.step_run_id, error)
        await conn.execute(
            f"""UPDATE jobs SET status='QUEUED', {_CLEAR_LEASE}, ready_at = clock_timestamp() + make_interval(secs => $2),
                    queued_at=clock_timestamp(), updated_at=clock_timestamp() WHERE job_id=$1""", j["job_id"], delay)
        await transition(conn, j["job_id"], "RUNNING", "QUEUED", step=step, attempt=attempt, worker_id=worker_id,
                         reason=f"transient error, retry {attempt + 1}/{pol.max_attempts} in {delay:.2f}s: {error}")
        log("step retry scheduled", job_id=j["job_id"], step=step, attempt=attempt, delay_s=round(delay, 3), error=error)
        return "retry"


# --------------------------------------------------------------------------- recovery / timers
async def requeue_lost(conn: asyncpg.Connection, job_ids_sql: str, args: tuple, reason: str, worker_id: str) -> int:
    """Return jobs whose lease holder is gone to QUEUED (counts as a failed attempt)."""
    s = S()
    n = 0
    async with conn.transaction():
        rows = await conn.fetch(job_ids_sql, *args)
        for j in rows:
            step, attempt = j["next_step"], j["attempt"]
            await conn.execute("""UPDATE step_runs SET status='lost', finished_at=clock_timestamp(), error=$3
                                  WHERE job_id=$1 AND lease_token=$2 AND status='running'""",
                               j["job_id"], j["lease_token"], reason)
            # calls that were in flight have an unknown outcome
            await conn.execute("""UPDATE calls SET outcome='uncertain' WHERE job_id=$1 AND step_seq=$2 AND attempt=$3
                                  AND outcome IS NULL""", j["job_id"], j["step_seq"], attempt)
            if attempt >= s.policies[step].max_attempts:
                await _terminal(conn, j, "FAILED",
                                f"step {step}: worker lost on {attempt}/{s.policies[step].max_attempts} attempts", worker_id)
            else:
                await conn.execute(
                    f"""UPDATE jobs SET status='QUEUED', {_CLEAR_LEASE}, ready_at=clock_timestamp(), queued_at=clock_timestamp(),
                           updated_at=clock_timestamp() WHERE job_id=$1""", j["job_id"])
                await transition(conn, j["job_id"], "RUNNING", "QUEUED", step=step, attempt=attempt, worker_id=worker_id,
                                 reason=reason)
                log("job requeued after worker loss", job_id=j["job_id"], step=step, attempt=attempt, reason=reason)
            n += 1
        if n:
            await notify(conn, "jobs")
    return n


async def expire_leases(conn, worker_id: str) -> int:
    return await requeue_lost(
        conn, """SELECT * FROM jobs WHERE status='RUNNING' AND lease_expires_at < clock_timestamp()
                 FOR UPDATE SKIP LOCKED""", (), "lease expired (worker lost or stalled)", worker_id)


async def reclaim_own(conn, worker_id: str) -> int:
    """On startup: leases held by this worker id belong to a dead previous incarnation."""
    return await requeue_lost(
        conn, "SELECT * FROM jobs WHERE status='RUNNING' AND lease_owner=$1 FOR UPDATE SKIP LOCKED",
        (worker_id,), "worker restarted: previous incarnation's lease reclaimed", worker_id)


async def enforce_deadlines(conn, worker_id: str) -> int:
    n = 0
    async with conn.transaction():
        rows = await conn.fetch(
            """SELECT * FROM jobs j WHERE status IN ('QUEUED','RUNNING','WAITING_EVENT')
                 AND deadline_at <= clock_timestamp() AND NOT commit_point
                 AND NOT EXISTS (SELECT 1 FROM events e WHERE e.job_id=j.job_id AND e.processed_at IS NULL
                                 AND e.received_at <= j.deadline_at)
               FOR UPDATE SKIP LOCKED""")
        for j in rows:
            # fresh-snapshot re-check under the lock (see claim)
            if await conn.fetchval("""SELECT 1 FROM events WHERE job_id=$1 AND processed_at IS NULL
                                      AND received_at <= $2""", j["job_id"], j["deadline_at"]):
                continue
            where = {"QUEUED": "in queue", "RUNNING": f"while running {j['next_step']}",
                     "WAITING_EVENT": "while waiting for approval"}[j["status"]]
            await _terminal(conn, j, "TIMED_OUT", f"deadline {j['deadline_at'].isoformat()} passed {where}", worker_id)
            n += 1
        if n:
            await notify(conn, "jobs")
    return n


async def floor_vtime(conn, tenant: str) -> None:
    """A tenant that (re)enters the backlog -- new job, or an approval re-queues its only job --
    starts at the current virtual-time floor so it cannot "bank" credit while idle
    (start-time fair queueing). Must run before the job becomes QUEUED."""
    await conn.execute(
        """UPDATE tenants SET vtime = GREATEST(vtime, COALESCE((SELECT min(t2.vtime) FROM tenants t2
             WHERE EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id=t2.tenant_id AND j.status IN ('QUEUED','RUNNING'))), 0))
           WHERE tenant_id=$1 AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id=$1 AND j.status IN ('QUEUED','RUNNING'))""",
        tenant)


# --------------------------------------------------------------------------- external events
async def submit_event(conn, job_id: uuid.UUID, event_id: str, etype: str, payload: dict) -> dict:
    async with conn.transaction():
        # Receipt takes the job row lock: receipt is thereby ordered with step commits, deadline
        # expiry and other events, and received_at (taken after the lock) reflects that order.
        exists = await conn.fetchval("SELECT 1 FROM jobs WHERE job_id=$1 FOR UPDATE", job_id)
        if not exists:
            return {"accepted": False, "error": "unknown job"}
        owner = await conn.fetchval("SELECT job_id FROM events WHERE event_id=$1", event_id)
        if owner is not None and owner != job_id:
            # event_id is a global dedup key: reusing it for another job is a client error, not a duplicate
            return {"accepted": False, "conflict": True, "error": "event_id already used for another job"}
        row = await conn.fetchrow(
            """INSERT INTO events (event_id, job_id, type, payload, received_at) VALUES ($1,$2,$3,$4, clock_timestamp())
               ON CONFLICT (event_id) DO NOTHING RETURNING received_at""", event_id, job_id, etype, payload)
        dup = row is None
        await conn.execute("INSERT INTO event_receipts (event_id, job_id, type, duplicate) VALUES ($1,$2,$3,$4)",
                           event_id, job_id, etype, dup)
        if not dup:
            await notify(conn, "events", str(job_id))
    log("event received" + (" (duplicate)" if dup else ""), job_id=job_id, event_id=event_id, type=etype)
    if dup:
        prev = await conn.fetchrow("SELECT outcome, processed_at FROM events WHERE event_id=$1", event_id)
        return {"accepted": True, "duplicate": True, "outcome": prev["outcome"]}
    return {"accepted": True, "duplicate": False, "received_at": row["received_at"].isoformat()}


async def process_job_events(conn: asyncpg.Connection, job_id: uuid.UUID, worker_id: str) -> int:
    s = S()
    async with conn.transaction():
        j = await conn.fetchrow("SELECT * FROM jobs WHERE job_id=$1 FOR UPDATE", job_id)
        if j is None:
            return 0
        evs = await conn.fetch("""SELECT * FROM events WHERE job_id=$1 AND processed_at IS NULL
                                  ORDER BY received_at, event_id FOR UPDATE""", job_id)
        for ev in evs:
            outcome, detail, new = _decide_event(j, ev, s)
            if new is not None:
                status, reason = new
                if status == "CANCELLED":
                    await _apply_cancel_in_tx(conn, j, ev, worker_id)
                elif status in TERMINAL:
                    await _terminal(conn, j, status, reason, worker_id, ev["event_id"])
                elif status == "QUEUED":  # approval decision
                    ctx = dict(j["context"])
                    if ev["type"] == "approval.granted":
                        nxt = "publish"
                        ctx["approval"] = {"approval_id": str(j["approval_id"]), "by": ev["payload"].get("by")}
                    else:
                        nxt = "draft"
                        ctx["feedback"] = ev["payload"].get("comment", "rejected without comment")
                        ctx["revisions"] = int(ctx.get("revisions", 0)) + 1
                    # An approval received before the deadline but processed after it (e.g. workers were
                    # down) is honoured: the job goes straight to the commit point, since no cancel/deadline
                    # window is left.
                    past_deadline = await conn.fetchval("SELECT clock_timestamp() > $1", j["deadline_at"])
                    await floor_vtime(conn, j["tenant_id"])
                    await conn.execute(
                        """UPDATE jobs SET status='QUEUED', next_step=$2, context=$3, approval_id=NULL, attempt=0,
                               ready_at=clock_timestamp(), queued_at=clock_timestamp(), updated_at=clock_timestamp(),
                               commit_point = commit_point OR ($4 AND $2 = 'publish')
                           WHERE job_id=$1""", job_id, nxt, ctx, past_deadline)
                    await transition(conn, job_id, "WAITING_EVENT", "QUEUED", step=nxt, event_id=ev["event_id"],
                                     worker_id=worker_id, reason=reason)
                if status != "CANCELLED":
                    await conn.execute("UPDATE events SET processed_at=clock_timestamp(), outcome=$2, detail=$3 WHERE event_id=$1",
                                       ev["event_id"], outcome, detail)
                j = await conn.fetchrow("SELECT * FROM jobs WHERE job_id=$1", job_id)
            else:
                await conn.execute("UPDATE events SET processed_at=clock_timestamp(), outcome=$2, detail=$3 WHERE event_id=$1",
                                   ev["event_id"], outcome, detail)
            log("event processed", job_id=job_id, event_id=ev["event_id"], type=ev["type"], outcome=outcome,
                detail=detail)
        if evs:
            await notify(conn, "jobs")
    return len(evs)


def _decide_event(j, ev, s):
    """Pure decision: (outcome, detail, (new_status, reason) | None)."""
    st, et, p = j["status"], ev["type"], ev["payload"] or {}
    if st in TERMINAL:
        return "ignored_terminal", f"job already {st}", None
    if ev["received_at"] > j["deadline_at"] and not j["commit_point"]:
        return "late_after_deadline", "received after deadline", ("TIMED_OUT", "deadline passed (detected on event)")
    if et == "job.cancel":
        if j["commit_point"]:
            return "too_late_commit_point", "publish already started", None
        return "applied", f"{st} -> CANCELLED", ("CANCELLED", "cancel event")
    if et in ("approval.granted", "approval.rejected"):
        if st != "WAITING_EVENT":
            return "invalid_state", f"job is {st}, not waiting for approval", None
        if str(p.get("approval_id")) != str(j["approval_id"]):
            return "stale_approval", f"approval_id {p.get('approval_id')} != current {j['approval_id']}", None
        if et == "approval.granted":
            return "applied", "WAITING_EVENT -> QUEUED (publish)", ("QUEUED", "approved")
        revisions = int((j["context"] or {}).get("revisions", 0))
        if revisions >= s.max_revisions:
            return "applied", "rejected; no revisions left", ("FAILED", f"draft rejected by reviewer: {p.get('comment', '')}")
        return "applied", "WAITING_EVENT -> QUEUED (re-draft)", ("QUEUED", "rejected -> revise draft")
    return "bad_type", f"unknown event type {et}", None
