"""Real-model demonstration (course Qwen server, OpenAI-compatible API).

Run 1: full lifecycle with the real LLM, approval decided by the LLM (approval=auto), the
       approval granted through the API if requested, publication registered.
Run 2: the worker is SIGKILLed in the middle of a real LLM call (draft step) and restarted;
       we record the uncertain call, the repeated call and the extra tokens.

    PYTHONPATH=. .venv/bin/python experiments/real_llm_run.py
"""
from __future__ import annotations

import time
import uuid

from experiments.common import client, environment, job_calls, q, save, wait_status, wait_until
from harness.devstack import Stack, reset_db

TOPIC = "Q3 operations review for the logistics company: what went wrong, why, and what to do in Q4"


def run() -> dict:
    reset_db()
    out = {"environment": environment(), "runs": []}
    with Stack(tag="real") as st:
        st.start_pubsvc()
        st.start_api()
        st.start_worker("w1")
        c = client(st)

        # ---- run 1: clean real run
        t0 = time.time()
        jid = c.post("/jobs", json={"tenant_id": "demo", "idempotency_key": "real-1", "topic": TOPIC,
                                    "llm": "real", "approval": "auto", "deadline_s": 900}).json()["job_id"]
        j = wait_status(c, jid, ("WAITING_EVENT", "SUCCEEDED", "FAILED"), timeout=600, poll=0.2)
        approval_wait = None
        if j["status"] == "WAITING_EVENT":
            ta = time.time()
            r = c.post(f"/jobs/{jid}/approve", json={"approval_id": j["approval_request"]["approval_id"], "by": "reviewer"})
            assert r.status_code == 202, r.text
            j = wait_status(c, jid, ("SUCCEEDED", "FAILED"), timeout=300, poll=0.1)
            approval_wait = time.time() - ta
        report = q("SELECT content FROM reports WHERE job_id=$1", uuid.UUID(jid))
        out["runs"].append({
            "name": "real_clean", "job_id": jid, "status": j["status"], "terminal_reason": j["terminal_reason"],
            "wall_s": time.time() - t0, "decisions": j["decisions"], "publication": j.get("publication"),
            "calls": job_calls(jid), "report": report[0]["content"] if report else None,
            "llm_calls": j["llm_calls"], "tokens_in": j["tokens_in"], "tokens_out": j["tokens_out"],
            "approval_phase_s": approval_wait,
        })
        print(out["runs"][-1]["status"], out["runs"][-1]["calls"])

        # ---- run 2: SIGKILL during the real LLM draft call
        t0 = time.time()
        jid = c.post("/jobs", json={"tenant_id": "demo", "idempotency_key": "real-2", "topic": TOPIC,
                                    "llm": "real", "approval": "none", "deadline_s": 900}).json()["job_id"]
        wait_until(lambda: q("""SELECT 1 FROM calls WHERE job_id=$1 AND step_name='draft' AND kind='llm'
                                AND outcome IS NULL""", uuid.UUID(jid)), timeout=600)
        time.sleep(1.0)  # the draft request is now in flight at the model server
        st.kill("w1")
        t_kill = time.time()
        time.sleep(2.0)
        t_restart = time.time()
        st.start_worker("w1")
        j = wait_status(c, jid, ("SUCCEEDED", "FAILED"), timeout=600, poll=0.2)
        resumed = q("""SELECT started_at FROM step_runs WHERE job_id=$1 AND step_name='draft' ORDER BY id""", uuid.UUID(jid))
        inc = q("SELECT * FROM worker_incarnations WHERE worker_id='w1' ORDER BY id")
        out["runs"].append({
            "name": "real_kill_during_llm_call", "job_id": jid, "status": j["status"],
            "terminal_reason": j["terminal_reason"], "wall_s": time.time() - t0,
            "killed_after_s": t_kill - t0, "downtime_s": t_restart - t_kill,
            "worker_ready_to_resume_s": (resumed[-1]["started_at"] - inc[-1]["ready_at"]).total_seconds(),
            "step_runs": q("""SELECT step_name, attempt, status, error, started_at, finished_at FROM step_runs
                              WHERE job_id=$1 ORDER BY id""", uuid.UUID(jid)),
            "calls": job_calls(jid),
            "publications": len(q("SELECT 1 FROM pub.publications WHERE job_id=$1", uuid.UUID(jid))),
            "report": (q("SELECT content FROM reports WHERE job_id=$1", uuid.UUID(jid)) or [{"content": None}])[0]["content"],
        })
        print(out["runs"][-1]["status"], out["runs"][-1]["calls"])
    save("real_llm_run", out)
    return out


if __name__ == "__main__":
    run()
