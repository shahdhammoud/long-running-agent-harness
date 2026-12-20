"""Automated checks of the key guarantees: idempotency, recovery, terminal states, cancellation,
duplicate events, deadlines and concurrency/admission limits.

    docker compose up -d && PYTHONPATH=. .venv/bin/python -m pytest -q tests
"""
from __future__ import annotations

import asyncio
import threading
import time
import uuid

import asyncpg
import httpx
import pytest

from experiments.common import q, wait_status, wait_until
from harness import db, engine
from harness.config import RetryPolicy, settings
from harness.devstack import Stack

U = uuid.UUID
FAST = {"llm_delay_s": 0.02, "draft_delay_s": 0.05, "tool_delay_s": 0.01, "jitter": 0.0}


def c_(st) -> httpx.Client:
    return httpx.Client(base_url=st.api, trust_env=False, timeout=30)


def new_job(c, tenant="t1", **kw) -> str:
    body = {"tenant_id": tenant, "idempotency_key": str(uuid.uuid4()), "approval": "none", "max_docs": 2,
            "deadline_s": 60, "sim": dict(FAST, **kw.pop("sim", {})), **kw}
    r = c.post("/jobs", json=body)
    assert r.status_code == 201, r.text
    return r.json()["job_id"]


def publications(jid) -> int:
    return len(q("SELECT 1 FROM pub.publications WHERE job_id=$1", U(jid)))


# ----------------------------------------------------------------------------- unit level
@pytest.mark.recovery
def test_backoff_is_bounded_and_growing():
    p = RetryPolicy(timeout_s=1, max_attempts=5, backoff_base_s=0.5, backoff_max_s=4)
    lo = [p.backoff(a, 0.0) for a in range(1, 7)]
    hi = [p.backoff(a, 0.999) for a in range(1, 7)]
    assert lo == sorted(lo) and max(hi) <= 4 * 1.2
    assert all(0.8 * min(4, 0.5 * 2 ** (a - 1)) <= p.backoff(a, 0.5) <= 1.2 * min(4, 0.5 * 2 ** (a - 1)) for a in range(1, 7))


@pytest.mark.lifecycle
def test_event_decision_rules():
    s = settings()
    from datetime import datetime, timedelta, timezone
    now = datetime.now(timezone.utc)
    base = {"status": "WAITING_EVENT", "approval_id": "a1", "deadline_at": now + timedelta(seconds=10),
            "commit_point": False, "context": {}}
    ev = lambda t, **p: {"type": t, "payload": p, "received_at": now}  # noqa: E731
    D = engine._decide_event
    assert D(base, ev("approval.granted", approval_id="a1"), s)[2] == ("QUEUED", "approved")
    assert D(base, ev("approval.granted", approval_id="old"), s)[0] == "stale_approval"
    assert D({**base, "status": "CANCELLED"}, ev("approval.granted", approval_id="a1"), s)[0] == "ignored_terminal"
    assert D({**base, "status": "RUNNING"}, ev("approval.granted", approval_id="a1"), s)[0] == "invalid_state"
    assert D({**base, "commit_point": True, "status": "QUEUED"}, ev("job.cancel"), s)[0] == "too_late_commit_point"
    assert D({**base, "deadline_at": now - timedelta(seconds=1)}, ev("job.cancel"), s)[2][0] == "TIMED_OUT"
    assert D({**base, "context": {"revisions": s.max_revisions}}, ev("approval.rejected", approval_id="a1"), s)[2][0] == "FAILED"


# ----------------------------------------------------------------------------- idempotency
@pytest.mark.recovery
def test_idempotent_job_creation(stack):
    c = c_(stack)
    body = {"tenant_id": "t1", "idempotency_key": "same-key", "approval": "none", "sim": FAST}
    ids, codes = [], []

    def go():
        r = c_(stack).post("/jobs", json=body)
        codes.append(r.status_code)
        ids.append(r.json()["job_id"])
    ts = [threading.Thread(target=go) for _ in range(10)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert len(set(ids)) == 1 and sorted(codes) == [200] * 9 + [201]
    assert q("SELECT count(*) n FROM jobs WHERE idempotency_key='same-key'")[0]["n"] == 1
    # same key, different request -> conflict, not a second job
    assert c.post("/jobs", json={**body, "topic": "other"}).status_code == 409
    # same key for another tenant is a different job
    assert c.post("/jobs", json={**body, "tenant_id": "t2"}).json()["job_id"] != ids[0]


@pytest.mark.recovery
def test_lost_ack_does_not_duplicate_publication(stack):
    c = c_(stack)
    jid = new_job(c, faults={"publish": {"1": "drop_ack"}})
    j = wait_status(c, jid, ("SUCCEEDED", "FAILED"), timeout=60)
    assert j["status"] == "SUCCEEDED"
    assert publications(jid) == 1
    reqs = [r["result"] for r in q("SELECT result FROM pub.requests WHERE job_id=$1 ORDER BY id", U(jid))]
    assert reqs == ["created", "replayed"]          # the side effect happened on attempt 1, replayed on attempt 2
    assert j["publication"]["replayed"] is True


@pytest.mark.recovery
def test_publish_outcome_is_reconciled_after_last_attempt(stack):
    """Every acknowledgement is lost: the lookup by key finds the publication, so the job succeeds."""
    stack.kill("w1")
    stack.start_worker("w1", env={"STEP_PUBLISH_MAX_ATTEMPTS": "2", "STEP_PUBLISH_TIMEOUT_S": "1"})
    c = c_(stack)
    lost = new_job(c, faults={"publish": {"1": "drop_ack", "2": "drop_ack"}})
    down = new_job(c, faults={"publish": {"1": "error_503", "2": "error_503"}})
    j = wait_status(c, lost, ("SUCCEEDED", "FAILED"), timeout=30)
    assert j["status"] == "SUCCEEDED" and j["publication"]["reconciled"] is True
    assert publications(lost) == 1
    j = wait_status(c, down, ("SUCCEEDED", "FAILED"), timeout=30)      # never published -> still FAILED
    assert j["status"] == "FAILED" and "publication lookup: not found" in j["terminal_reason"]
    assert publications(down) == 0


# ----------------------------------------------------------------------------- recovery
@pytest.mark.recovery
def test_resume_after_crash_between_steps(stack):
    c = c_(stack)
    stack.kill("w1")
    stack.start_worker("w1", env={"FAULT_CRASH": "after_commit:draft"})
    jid = new_job(c)
    wait_until(lambda: stack.procs["w1"].poll() is not None, timeout=30)
    stack.procs.pop("w1")
    assert q("SELECT status FROM jobs WHERE job_id=$1", U(jid))[0]["status"] == "QUEUED"
    stack.start_worker("w1")                         # no manual state change
    assert wait_status(c, jid, ("SUCCEEDED", "FAILED"))["status"] == "SUCCEEDED"
    drafts = q("SELECT status FROM step_runs WHERE job_id=$1 AND step_name='draft'", U(jid))
    assert [d["status"] for d in drafts] == ["succeeded"]          # persisted step not re-executed
    assert q("SELECT count(*) n FROM calls WHERE job_id=$1 AND step_name='draft'", U(jid))[0]["n"] == 1
    assert publications(jid) == 1


@pytest.mark.recovery
def test_resume_after_kill_during_llm_call_by_other_worker(stack):
    c = c_(stack)
    jid = new_job(c, sim={"draft_delay_s": 3.0})
    wait_until(lambda: q("SELECT 1 FROM calls WHERE job_id=$1 AND step_name='draft' AND outcome IS NULL", U(jid)))
    stack.kill("w1")
    stack.start_worker("w2")                          # different identity -> lease expiry (2 s in tests)
    assert wait_status(c, jid, ("SUCCEEDED", "FAILED"), timeout=60)["status"] == "SUCCEEDED"
    runs = [r["status"] for r in q("SELECT status FROM step_runs WHERE job_id=$1 AND step_name='draft' ORDER BY id", U(jid))]
    assert runs == ["lost", "succeeded"]
    outcomes = [r["outcome"] for r in q("SELECT outcome FROM calls WHERE job_id=$1 AND step_name='draft' ORDER BY id", U(jid))]
    assert outcomes == ["uncertain", "ok"]           # the lost call is reported as uncertain
    assert publications(jid) == 1


@pytest.mark.recovery
def test_transient_errors_bounded_then_failed(stack):
    c = c_(stack)
    jid = new_job(c, faults={"transient": {"draft": 99}})
    j = wait_status(c, jid, ("SUCCEEDED", "FAILED"), timeout=60)
    assert j["status"] == "FAILED"
    assert "exhausted 3/3 attempts" in j["terminal_reason"]
    assert len(q("SELECT 1 FROM step_runs WHERE job_id=$1 AND step_name='draft'", U(jid))) == 3


# ----------------------------------------------------------------------------- terminal states
@pytest.mark.lifecycle
def test_terminal_states_are_absorbing(stack):
    c = c_(stack)
    jid = new_job(c)
    wait_status(c, jid, "SUCCEEDED")

    async def tamper():
        conn = await db.connect()
        try:
            with pytest.raises(asyncpg.RaiseError):
                await conn.execute("UPDATE jobs SET status='QUEUED' WHERE job_id=$1", U(jid))
            with pytest.raises(asyncpg.RaiseError):
                await conn.execute("UPDATE jobs SET context='{}'::jsonb WHERE job_id=$1", U(jid))
        finally:
            await conn.close()
    asyncio.run(tamper())
    assert c.post(f"/jobs/{jid}/cancel", json={"event_id": "late-cancel"}).status_code == 202
    wait_until(lambda: q("SELECT outcome FROM events WHERE event_id='late-cancel'")[0]["outcome"])
    assert q("SELECT outcome FROM events WHERE event_id='late-cancel'")[0]["outcome"] == "ignored_terminal"
    assert c.get(f"/jobs/{jid}").json()["status"] == "SUCCEEDED"


# ----------------------------------------------------------------------------- events / cancellation
def _waiting_job(c, **kw):
    jid = new_job(c, approval="required", **kw)
    j = wait_status(c, jid, "WAITING_EVENT")
    return jid, j["approval_request"]["approval_id"]


@pytest.mark.lifecycle
def test_duplicate_event_single_transition(stack):
    c = c_(stack)
    jid, aid = _waiting_job(c)
    codes = [c.post(f"/jobs/{jid}/approve", json={"approval_id": aid, "event_id": "dup-1"}).status_code for _ in range(5)]
    assert codes == [202, 200, 200, 200, 200]
    wait_status(c, jid, "SUCCEEDED")
    assert len(q("SELECT 1 FROM transitions WHERE job_id=$1 AND from_status='WAITING_EVENT'", U(jid))) == 1
    assert publications(jid) == 1


@pytest.mark.lifecycle
def test_stale_and_wrong_state_approvals_ignored(stack):
    c = c_(stack)
    jid, aid = _waiting_job(c)
    c.post(f"/jobs/{jid}/approve", json={"approval_id": str(uuid.uuid4()), "event_id": "stale"})
    wait_until(lambda: q("SELECT outcome FROM events WHERE event_id='stale'")[0]["outcome"])
    assert q("SELECT outcome FROM events WHERE event_id='stale'")[0]["outcome"] == "stale_approval"
    assert c.get(f"/jobs/{jid}").json()["status"] == "WAITING_EVENT"


@pytest.mark.parametrize("state", ["QUEUED", "RUNNING", "WAITING_EVENT"])
@pytest.mark.lifecycle
def test_cancel_in_each_state(stack, state):
    c = c_(stack)
    if state == "QUEUED":
        c.put("/tenants/blocked", json={"max_active": 0})
        jid = new_job(c, tenant="blocked")
        time.sleep(0.3)
    elif state == "RUNNING":
        jid = new_job(c, sim={"draft_delay_s": 10})
        wait_until(lambda: q("SELECT 1 FROM calls WHERE job_id=$1 AND step_name='draft' AND outcome IS NULL", U(jid)))
    else:
        jid, _ = _waiting_job(c)
    assert c.get(f"/jobs/{jid}").json()["status"] == state
    c.post(f"/jobs/{jid}/cancel", json={"event_id": f"cx-{state}"})
    wait_status(c, jid, "CANCELLED", timeout=10)
    if state == "RUNNING":
        stopped = wait_until(lambda: q("""SELECT s.finished_at - e.received_at AS d FROM step_runs s, events e
                 WHERE s.job_id=$1 AND s.step_name='draft' AND s.finished_at IS NOT NULL AND e.event_id='cx-RUNNING'""",
                                       U(jid)), timeout=5)
        assert stopped[0]["d"].total_seconds() < 1.0       # in-flight call aborted promptly
        time.sleep(0.5)
        assert len(q("""SELECT 1 FROM step_runs s, events e WHERE s.job_id=$1 AND e.event_id='cx-RUNNING'
                        AND s.started_at > e.received_at""", U(jid))) == 0   # no new step after cancel
    assert publications(jid) == 0


@pytest.mark.lifecycle
def test_deadline_while_waiting(stack):
    c = c_(stack)
    jid, aid = _waiting_job(c, deadline_s=2)
    j = wait_status(c, jid, ("TIMED_OUT",), timeout=10)
    assert "waiting for approval" in j["terminal_reason"]
    c.post(f"/jobs/{jid}/approve", json={"approval_id": aid, "event_id": "too-late"})
    wait_until(lambda: q("SELECT outcome FROM events WHERE event_id='too-late'")[0]["outcome"])
    assert c.get(f"/jobs/{jid}").json()["status"] == "TIMED_OUT"


@pytest.mark.lifecycle
def test_wait_survives_restart(stack):
    c = c_(stack)
    jid, aid = _waiting_job(c)
    stack.kill("w1")
    time.sleep(0.5)
    stack.start_worker("w1")
    c.post(f"/jobs/{jid}/approve", json={"approval_id": aid})
    assert wait_status(c, jid, ("SUCCEEDED", "FAILED"))["status"] == "SUCCEEDED"


# ----------------------------------------------------------------------------- workload control
def _max_overlap(intervals):
    pts = sorted([(s, 1) for s, e in intervals] + [(e, -1) for s, e in intervals], key=lambda x: (x[0], x[1]))
    cur = best = 0
    for _, d in pts:
        cur += d
        best = max(best, cur)
    return best


@pytest.mark.scheduling
def test_concurrency_limits_respected(stack):
    stack.kill("w1")
    env = {"MAX_ACTIVE_STEPS": "3", "MAX_ACTIVE_PER_TENANT": "1", "WORKER_SLOTS": "4"}
    for w in ("wa", "wb"):
        stack.start_worker(w, env=env)
    c = c_(stack)
    jids = [new_job(c, tenant=f"t{i % 3}", sim={"llm_delay_s": 0.1, "draft_delay_s": 0.3}) for i in range(12)]
    for j in jids:
        wait_status(c, j, ("SUCCEEDED", "FAILED"), timeout=120)
    runs = q("SELECT tenant_id, started_at, finished_at FROM step_runs")
    iv = [(r["started_at"], r["finished_at"]) for r in runs]
    assert _max_overlap(iv) <= 3
    for t in ("t0", "t1", "t2"):
        assert _max_overlap([(r["started_at"], r["finished_at"]) for r in runs if r["tenant_id"] == t]) <= 1


@pytest.mark.scheduling
def test_admission_limit_rejects_with_429(stack):
    st2 = Stack(env={"MAX_QUEUED": "3", "MAX_QUEUED_PER_TENANT": "2"}, tag="test2", api_port=18081, pub_port=18090)
    st2.start_api()
    try:
        c = httpx.Client(base_url=st2.api, trust_env=False)
        c.put("/tenants/blocked", json={"max_active": 0})
        body = lambda t: {"tenant_id": t, "approval": "none", "sim": FAST}  # noqa: E731
        codes = [c.post("/jobs", json=body("blocked")).status_code for _ in range(3)]
        assert codes == [201, 201, 429]                       # per-tenant queue limit
        c.put("/tenants/other", json={"max_active": 0})
        r = c.post("/jobs", json=body("other"))
        assert r.status_code == 201
        r = c.post("/jobs", json=body("third"))
        assert r.status_code == 429 and r.json()["error"] == "rejected_global_queue"
        assert r.headers["Retry-After"]
    finally:
        st2.down()


@pytest.mark.scheduling
def test_waiting_jobs_are_bounded(stack):
    """Jobs waiting for approval hold no slot, but their number is limited at admission."""
    _waiting_job(c_(stack))
    st2 = Stack(env={"MAX_WAITING": "1"}, tag="test2", api_port=18081, pub_port=18090)
    st2.start_api()
    try:
        r = httpx.post(f"{st2.api}/jobs", json={"tenant_id": "t2", "approval": "none", "sim": FAST}, trust_env=False)
        assert r.status_code == 429 and r.json()["error"] == "rejected_waiting_limit" and r.headers["Retry-After"]
    finally:
        st2.down()


@pytest.mark.scheduling
def test_fair_scheduler_does_not_starve_light_tenant(stack):
    stack.kill("w1")
    stack.start_worker("w1", env={"MAX_ACTIVE_STEPS": "1", "SCHED_POLICY": "fair"})
    c = c_(stack)
    heavy = [new_job(c, tenant="heavy", sim={"llm_delay_s": 0.05}) for _ in range(8)]
    time.sleep(0.3)
    light = new_job(c, tenant="light", sim={"llm_delay_s": 0.05})
    wait_status(c, light, "SUCCEEDED", timeout=120)
    unfinished_heavy = sum(1 for h in heavy if c.get(f"/jobs/{h}").json()["status"] != "SUCCEEDED")
    assert unfinished_heavy >= 4    # the light job finished while most of the heavy backlog was still queued


@pytest.mark.lifecycle
def test_approval_received_before_deadline_is_honoured_after_worker_outage(stack):
    """Rule 2: an event takes effect at its durable receipt, even if processed after the deadline."""
    c = c_(stack)
    jid, aid = _waiting_job(c, deadline_s=3)
    stack.kill("w1")                                   # nobody processes events or deadlines now
    assert c.post(f"/jobs/{jid}/approve", json={"approval_id": aid}).status_code == 202
    dl = q("SELECT deadline_at FROM jobs WHERE job_id=$1", U(jid))[0]["deadline_at"]
    wait_until(lambda: q("SELECT clock_timestamp() > $1 AS x", dl)[0]["x"], timeout=10)
    stack.start_worker("w1")
    assert wait_status(c, jid, ("SUCCEEDED", "TIMED_OUT", "FAILED"))["status"] == "SUCCEEDED"
    assert publications(jid) == 1


@pytest.mark.lifecycle
def test_cancel_racing_approval_follows_receipt_order(stack):
    """Approve and cancel fired together many times: cancel wins unless publish was already claimed; never a violation."""
    c = c_(stack)
    for k in range(8):
        jid, aid = _waiting_job(c)
        b = threading.Barrier(2)

        def fire(path, body):
            cl = c_(stack)
            b.wait()
            cl.post(path, json=body)
        ts = [threading.Thread(target=fire, args=(f"/jobs/{jid}/approve", {"approval_id": aid})),
              threading.Thread(target=fire, args=(f"/jobs/{jid}/cancel", {"event_id": f"r{k}"}))]
        [t.start() for t in ts]
        [t.join() for t in ts]
        final = wait_status(c, jid, ("SUCCEEDED", "CANCELLED", "FAILED"))["status"]
        time.sleep(0.1)
        ev = {e["type"]: e for e in q("SELECT * FROM events WHERE job_id=$1", U(jid))}
        claim = q("""SELECT min(at) t FROM transitions WHERE job_id=$1 AND to_status='RUNNING' AND step_name='publish'""",
                  U(jid))[0]["t"]
        cancel_rt = ev["job.cancel"]["received_at"]
        if cancel_rt < ev["approval.granted"]["received_at"] or claim is None or cancel_rt < claim:
            assert final == "CANCELLED" and publications(jid) == 0
        else:
            assert final == "SUCCEEDED" and publications(jid) == 1


@pytest.mark.scheduling
def test_token_budget_is_a_hard_limit(stack):
    stack.kill("w1")
    stack.start_worker("w1", env={"MAX_JOB_TOKENS": "50"})
    c = c_(stack)
    jid = new_job(c)
    j = wait_status(c, jid, ("SUCCEEDED", "FAILED"))
    assert j["status"] == "FAILED" and "token budget exhausted" in j["terminal_reason"]
    assert publications(jid) == 0


@pytest.mark.scheduling
def test_waiting_job_holds_no_execution_slot(stack):
    stack.kill("w1")
    stack.start_worker("w1", env={"MAX_ACTIVE_STEPS": "1"})
    c = c_(stack)
    waiting, _ = _waiting_job(c)                       # occupies no slot while waiting
    other = new_job(c)
    assert wait_status(c, other, ("SUCCEEDED", "FAILED"))["status"] == "SUCCEEDED"
    assert c.get(f"/jobs/{waiting}").json()["status"] == "WAITING_EVENT"


@pytest.mark.lifecycle
def test_rejection_redrafts_with_new_approval_id(stack):
    c = c_(stack)
    jid, aid1 = _waiting_job(c)
    c.post(f"/jobs/{jid}/reject", json={"approval_id": aid1, "comment": "add risks"})
    j2 = wait_until(lambda: (lambda j: j if j["status"] == "WAITING_EVENT"
                             and j["approval_request"]["approval_id"] != aid1 else None)(c.get(f"/jobs/{jid}").json()))
    assert j2["approval_request"]["draft_version"] == 2
    c.post(f"/jobs/{jid}/approve", json={"approval_id": aid1, "event_id": "old-id"})   # stale correlation
    wait_until(lambda: q("SELECT outcome FROM events WHERE event_id='old-id'")[0]["outcome"])
    assert q("SELECT outcome FROM events WHERE event_id='old-id'")[0]["outcome"] == "stale_approval"
    c.post(f"/jobs/{jid}/reject", json={"approval_id": j2["approval_request"]["approval_id"], "comment": "no"})
    j = wait_status(c, jid, ("FAILED", "SUCCEEDED"))
    assert j["status"] == "FAILED" and "rejected" in j["terminal_reason"]     # MAX_REVISIONS=1 exhausted


@pytest.mark.lifecycle
def test_event_body_job_id_must_match_url(stack):
    c = c_(stack)
    jid, aid = _waiting_job(c)
    r = c.post(f"/jobs/{jid}/events", json={"event_id": "x1", "job_id": str(uuid.uuid4()), "type": "approval.granted",
                                            "payload": {"approval_id": aid}})
    assert r.status_code == 400
    r = c.post(f"/jobs/{jid}/events", json={"event_id": "x2", "job_id": jid, "type": "approval.granted",
                                            "payload": {"approval_id": aid}})
    assert r.status_code == 202
    assert wait_status(c, jid, "SUCCEEDED")["status"] == "SUCCEEDED"


@pytest.mark.scheduling
def test_worker_can_join_a_busy_system(stack):
    """Regression: a worker starting under load must not run DDL (deadlocked before the fix)."""
    c = c_(stack)
    jids = [new_job(c, sim={"llm_delay_s": 0.1}) for _ in range(10)]
    for w in ("w2", "w3"):
        stack.start_worker(w)
    for j in jids:
        assert wait_status(c, j, ("SUCCEEDED", "FAILED"), timeout=120)["status"] == "SUCCEEDED"


@pytest.mark.lifecycle
def test_event_id_reused_for_other_job_is_rejected(stack):
    """event_id is a global dedup key: reusing it for another job must not be silently merged."""
    c = c_(stack)
    j1, a1 = _waiting_job(c)
    j2, a2 = _waiting_job(c)
    assert c.post(f"/jobs/{j1}/approve", json={"approval_id": a1, "event_id": "shared-id"}).status_code == 202
    assert c.post(f"/jobs/{j2}/approve", json={"approval_id": a2, "event_id": "shared-id"}).status_code == 409
    assert c.post(f"/jobs/{j1}/approve", json={"approval_id": a1, "event_id": "shared-id"}).status_code == 200
    assert wait_status(c, j1, "SUCCEEDED")["status"] == "SUCCEEDED"
    assert c.get(f"/jobs/{j2}").json()["status"] == "WAITING_EVENT"
