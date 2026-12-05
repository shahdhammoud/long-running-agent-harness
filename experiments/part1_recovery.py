"""Part 1 - an agent that survives a restart. Simulated LLM/tools (deterministic, seeded).

Scenarios (each repeated REPS times):
  baseline            no failure
  kill_between_steps  worker exits right after committing `draft` (FAULT_CRASH=after_commit:draft),
                      restarted with the same WORKER_ID 1 s later
  kill_during_llm_same   SIGKILL while the draft LLM call is in flight; same WORKER_ID restarts
                         (previous incarnation's lease reclaimed at startup)
  kill_during_llm_other  SIGKILL during the draft LLM call; a *different* worker takes over after
                         the lease expires (LEASE_TTL_S)
  kill_during_tool_call  SIGKILL during a document-tool call (read_doc); same WORKER_ID restarts
  lost_ack_timeout    publication committed by the service but the ack never arrives (client timeout)
  lost_ack_crash      publication committed, ack pending, worker SIGKILLed -> restart
  lost_ack_no_idem    counterfactual: same as lost_ack_timeout with PUBLISH_IDEMPOTENCY=0
  transient_recover   draft fails transiently twice, succeeds on attempt 3
  transient_exhaust   draft always fails transiently -> FAILED after max attempts

    PYTHONPATH=. .venv/bin/python experiments/part1_recovery.py [REPS]
"""
from __future__ import annotations

import sys
import time
import uuid

from experiments.common import client, environment, job_calls, q, save, wait_status, wait_until
from harness.devstack import Stack, reset_db

REPS = int(sys.argv[1]) if len(sys.argv) > 1 else 5
SIM = {"llm_delay_s": 0.3, "draft_delay_s": 2.0, "tool_delay_s": 0.1, "jitter": 0.1}


def job_req(seed: int, **kw) -> dict:
    return {"tenant_id": "t1", "idempotency_key": f"p1-{uuid.uuid4()}", "approval": "none", "max_docs": 3,
            "deadline_s": 300, "sim": dict(SIM, seed=seed), **kw}


def db_now():
    return q("SELECT clock_timestamp() AS t")[0]["t"]


def facts(jid: str) -> dict:
    u = uuid.UUID(jid)
    j = q("SELECT * FROM jobs WHERE job_id=$1", u)[0]
    runs = q("SELECT step_seq, step_name, attempt, status, error, started_at, finished_at FROM step_runs WHERE job_id=$1 ORDER BY id", u)
    pubs = q("SELECT * FROM pub.publications WHERE job_id=$1", u)
    reqs = q("SELECT result, fault FROM pub.requests WHERE job_id=$1 ORDER BY id", u)
    executed = {}
    for r in runs:
        executed.setdefault((r["step_seq"], r["step_name"]), []).append(r["status"])
    reexecuted_after_success = sum(1 for sts in executed.values() if sts.count("succeeded") > 1)
    return {
        "job_id": jid, "status": j["status"], "terminal_reason": j["terminal_reason"],
        "completion_s": (j["finished_at"] - j["created_at"]).total_seconds() if j["finished_at"] else None,
        "step_runs": len(runs), "steps_succeeded_twice": reexecuted_after_success,
        "retried_runs": [r for r in runs if r["status"] != "succeeded"],
        "calls": job_calls(jid), "publications": len(pubs), "duplicate_publications": max(0, len(pubs) - 1),
        "pub_requests": reqs,
    }


def resume_after(jid: str, worker_id: str, step_seq_min: int | None = None) -> float | None:
    """Seconds from the newest incarnation's ready_at to the next step start of the job."""
    inc = q("SELECT ready_at FROM worker_incarnations WHERE worker_id=$1 ORDER BY id DESC LIMIT 1", worker_id)[0]
    r = q("SELECT min(started_at) t FROM step_runs WHERE job_id=$1 AND started_at >= $2", uuid.UUID(jid), inc["ready_at"])
    return (r[0]["t"] - inc["ready_at"]).total_seconds() if r[0]["t"] else None


def run() -> dict:
    out = {"environment": environment(), "reps": REPS, "sim": SIM, "scenarios": {}}

    def scenario(name):
        out["scenarios"].setdefault(name, [])
        return out["scenarios"][name]

    reset_db()
    with Stack(tag="p1") as st:
        st.start_pubsvc()
        st.start_api()
        c = client(st)
        for i in range(REPS):
            seed = 1000 + i
            print(f"--- rep {i}")
            # ---------------- baseline
            st.start_worker("w1")
            jid = c.post("/jobs", json=job_req(seed)).json()["job_id"]
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            scenario("baseline").append(facts(jid))
            st.kill("w1")

            # ---------------- kill between two steps (after draft commit)
            st.start_worker("w1", env={"FAULT_CRASH": "after_commit:draft"})
            jid = c.post("/jobs", json=job_req(seed)).json()["job_id"]
            wait_until(lambda: st.procs["w1"].poll() is not None, timeout=60)
            st.procs.pop("w1")
            t_dead = db_now()
            time.sleep(1.0)
            st.start_worker("w1")
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            f = facts(jid)
            f["resume_s"] = resume_after(jid, "w1")
            f["draft_runs"] = sum(1 for r in q("SELECT 1 FROM step_runs WHERE job_id=$1 AND step_name='draft'", uuid.UUID(jid)))
            f["downtime_s"] = 1.0
            scenario("kill_between_steps").append(f)
            st.kill("w1")

            # ---------------- kill during LLM call: same worker id restarts
            st.start_worker("w1")
            jid = c.post("/jobs", json=job_req(seed)).json()["job_id"]
            wait_until(lambda: q("""SELECT 1 FROM calls WHERE job_id=$1 AND step_name='draft' AND outcome IS NULL""",
                                 uuid.UUID(jid)), timeout=60)
            time.sleep(0.8)
            st.kill("w1")
            t_kill = db_now()
            time.sleep(1.0)
            st.start_worker("w1")
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            f = facts(jid)
            f["resume_s"] = resume_after(jid, "w1")
            lost = q("SELECT finished_at FROM step_runs WHERE job_id=$1 AND status='lost'", uuid.UUID(jid))
            f["loss_detected_after_kill_s"] = (lost[0]["finished_at"] - t_kill).total_seconds() if lost else None
            scenario("kill_during_llm_same").append(f)
            st.kill("w1")

            # ---------------- kill during LLM call: another worker takes over via lease expiry
            st.start_worker("w1")
            jid = c.post("/jobs", json=job_req(seed)).json()["job_id"]
            wait_until(lambda: q("""SELECT 1 FROM calls WHERE job_id=$1 AND step_name='draft' AND outcome IS NULL""",
                                 uuid.UUID(jid)), timeout=60)
            time.sleep(0.8)
            st.kill("w1")
            t_kill = db_now()
            st.start_worker("w2")
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            f = facts(jid)
            lost = q("SELECT finished_at FROM step_runs WHERE job_id=$1 AND status='lost'", uuid.UUID(jid))
            f["loss_detected_after_kill_s"] = (lost[0]["finished_at"] - t_kill).total_seconds() if lost else None
            nxt = q("""SELECT min(started_at) t FROM step_runs WHERE job_id=$1 AND worker_id='w2'""", uuid.UUID(jid))
            f["resume_after_kill_s"] = (nxt[0]["t"] - t_kill).total_seconds()
            f["resume_s"] = resume_after(jid, "w2")
            scenario("kill_during_llm_other").append(f)
            st.kill("w2")

            # ---------------- kill during a TOOL call (document fetch, 2 s); same worker id restarts
            st.start_worker("w1")
            jid = c.post("/jobs", json=job_req(seed, sim=dict(SIM, seed=seed, tool_delay_s=2.0))).json()["job_id"]
            wait_until(lambda: q("""SELECT 1 FROM calls WHERE job_id=$1 AND name='get_document' AND outcome IS NULL""",
                                 uuid.UUID(jid)), timeout=60)
            time.sleep(0.8)
            st.kill("w1")
            t_kill = db_now()
            time.sleep(1.0)
            st.start_worker("w1")
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            f = facts(jid)
            f["resume_s"] = resume_after(jid, "w1")
            lost = q("SELECT finished_at FROM step_runs WHERE job_id=$1 AND status='lost'", uuid.UUID(jid))
            f["loss_detected_after_kill_s"] = (lost[0]["finished_at"] - t_kill).total_seconds() if lost else None
            scenario("kill_during_tool_call").append(f)
            st.kill("w1")

            # ---------------- lost acknowledgement (timeout) -> retry with same idempotency key
            st.start_worker("w1")
            jid = c.post("/jobs", json=job_req(seed, faults={"publish": {"1": "drop_ack"}})).json()["job_id"]
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            scenario("lost_ack_timeout").append(facts(jid))

            # ---------------- lost acknowledgement + crash while waiting for the ack
            jid = c.post("/jobs", json=job_req(seed, faults={"publish": {"1": "drop_ack"}})).json()["job_id"]
            wait_until(lambda: q("SELECT 1 FROM pub.publications WHERE job_id=$1", uuid.UUID(jid)), timeout=60)
            time.sleep(0.2)
            st.kill("w1")
            time.sleep(0.5)
            st.start_worker("w1")
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            scenario("lost_ack_crash").append(facts(jid))
            st.kill("w1")

            # ---------------- counterfactual: no idempotency key
            st.start_worker("w1", env={"PUBLISH_IDEMPOTENCY": "0"})
            jid = c.post("/jobs", json=job_req(seed, faults={"publish": {"1": "drop_ack"}})).json()["job_id"]
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            scenario("lost_ack_no_idem").append(facts(jid))
            st.kill("w1")

            # ---------------- transient errors
            st.start_worker("w1")
            jid = c.post("/jobs", json=job_req(seed, faults={"transient": {"draft": 2}})).json()["job_id"]
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            scenario("transient_recover").append(facts(jid))
            jid = c.post("/jobs", json=job_req(seed, faults={"transient": {"draft": 99}})).json()["job_id"]
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            f = facts(jid)
            runs = q("""SELECT attempt, started_at, finished_at FROM step_runs WHERE job_id=$1 AND step_name='draft'
                        ORDER BY attempt""", uuid.UUID(jid))
            f["retry_gaps_s"] = [(runs[k + 1]["started_at"] - runs[k]["finished_at"]).total_seconds()
                                 for k in range(len(runs) - 1)]
            scenario("transient_exhaust").append(f)
            st.kill("w1")
    save("part1_recovery", out)
    return out


if __name__ == "__main__":
    run()
