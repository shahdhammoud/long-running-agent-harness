"""Part 2 - event-driven lifecycle: approval, deadlines, cancellation, duplicates, races, restarts.
Simulated LLM/tools. Results -> results/part2_lifecycle.json

    PYTHONPATH=. .venv/bin/python experiments/part2_lifecycle.py [TRIALS]
"""
from __future__ import annotations

import random
import sys
import threading
import time
import uuid

from experiments.common import client, environment, pct, q, save, wait_status, wait_until
from harness.devstack import LOGS, Stack, reset_db

TRIALS = int(sys.argv[1]) if len(sys.argv) > 1 else 30
REPS = 10
SIM = {"llm_delay_s": 0.05, "draft_delay_s": 0.3, "tool_delay_s": 0.02, "jitter": 0.1}
U = uuid.UUID


def req(tenant="t1", **kw) -> dict:
    sim = dict(SIM, **kw.pop("sim", {}))
    return {"tenant_id": tenant, "idempotency_key": f"p2-{uuid.uuid4()}", "approval": "required", "max_docs": 2,
            "deadline_s": 120, "sim": sim, **kw}


def to_waiting(c, **kw) -> tuple[str, str]:
    jid = c.post("/jobs", json=req(**kw)).json()["job_id"]
    j = wait_status(c, jid, "WAITING_EVENT", timeout=60)
    return jid, j["approval_request"]["approval_id"]


def ev_rows(jid):
    return q("SELECT event_id, type, received_at, processed_at, outcome, detail FROM events WHERE job_id=$1 ORDER BY received_at", U(jid))


def trans(jid):
    return q("SELECT from_status, to_status, step_name, event_id, reason, at FROM transitions WHERE job_id=$1 ORDER BY id", U(jid))


def pubs(jid):
    return len(q("SELECT 1 FROM pub.publications WHERE job_id=$1", U(jid)))


def status(jid):
    return q("SELECT status, terminal_reason, deadline_at, finished_at FROM jobs WHERE job_id=$1", U(jid))[0]


def check_approve_cancel_race(jid) -> dict:
    """Replay the documented rule against the recorded timeline and compare with the outcome."""
    evs = {e["type"]: e for e in ev_rows(jid)}
    a, cn = evs["approval.granted"], evs["job.cancel"]
    tr = trans(jid)
    pub_claim = next((t["at"] for t in tr if t["to_status"] == "RUNNING" and t["step_name"] == "publish"), None)
    final = status(jid)["status"]
    if cn["received_at"] < a["received_at"]:
        order = "cancel<approve"
        expected = ("CANCELLED", "ignored_terminal", "applied", 0)
    elif pub_claim is not None and pub_claim < cn["received_at"]:
        order = "approve<publish_claim<cancel"
        expected = ("SUCCEEDED", "applied", ("too_late_commit_point", "ignored_terminal"), 1)
    else:
        order = "approve<cancel<publish_claim"
        expected = ("CANCELLED", "applied", "applied", 0)
    got = (final, a["outcome"], cn["outcome"], pubs(jid))

    def match(e, g):
        return g in e if isinstance(e, tuple) else e == g
    ok = all(match(e, g) for e, g in zip(expected, got))
    return {"order": order, "final": final, "approve_outcome": a["outcome"], "cancel_outcome": cn["outcome"],
            "publications": got[3], "rule_ok": ok}


def run() -> dict:
    out = {"environment": environment(), "trials": TRIALS, "reps": REPS, "sim": SIM, "scenarios": {}}
    S = out["scenarios"]
    reset_db()
    with Stack(tag="p2") as st:
        st.start_pubsvc()
        st.start_api()
        st.start_worker("w1")
        c = client(st)

        # 1. approval arrives on time
        S["approval_on_time"] = []
        for _ in range(REPS):
            jid, aid = to_waiting(c)
            r = c.post(f"/jobs/{jid}/approve", json={"approval_id": aid, "event_id": f"ap-{uuid.uuid4()}"})
            j = wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            S["approval_on_time"].append({"job_id": jid, "status": j["status"], "http": r.status_code,
                                          "publications": pubs(jid)})
        print("1 done")

        # 2. approval never arrives -> TIMED_OUT at the deadline
        S["approval_timeout"] = []
        jobs = []
        for _ in range(REPS):
            jid = c.post("/jobs", json=req(deadline_s=4)).json()["job_id"]
            jobs.append(jid)
        for jid in jobs:
            j = wait_status(c, jid, ("TIMED_OUT", "SUCCEEDED", "FAILED"), timeout=30)
            s = status(jid)
            S["approval_timeout"].append({"job_id": jid, "status": j["status"], "reason": s["terminal_reason"],
                                          "timeout_lateness_s": (s["finished_at"] - s["deadline_at"]).total_seconds(),
                                          "was_waiting": any(t["to_status"] == "WAITING_EVENT" for t in trans(jid))})
        print("2 done")

        # 3. duplicate delivery: same event 5x concurrently + a second logical approval (new event_id)
        S["duplicate_events"] = []
        for _ in range(REPS):
            jid, aid = to_waiting(c)
            eid = f"ap-{uuid.uuid4()}"
            codes = []

            def send():
                codes.append(client(st).post(f"/jobs/{jid}/approve", json={"approval_id": aid, "event_id": eid}).status_code)
            ts = [threading.Thread(target=send) for _ in range(5)]
            [t.start() for t in ts]
            [t.join() for t in ts]
            wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            c.post(f"/jobs/{jid}/approve", json={"approval_id": aid, "event_id": f"ap-{uuid.uuid4()}"})  # logical dup
            c.post(f"/jobs/{jid}/approve", json={"approval_id": aid, "event_id": eid})                  # late redelivery
            time.sleep(0.3)
            tr = trans(jid)
            S["duplicate_events"].append({
                "job_id": jid, "status": status(jid)["status"], "http_codes": sorted(codes),
                "receipts": len(q("SELECT 1 FROM event_receipts WHERE job_id=$1", U(jid))),
                "duplicate_receipts": len(q("SELECT 1 FROM event_receipts WHERE job_id=$1 AND duplicate", U(jid))),
                "event_outcomes": [e["outcome"] for e in ev_rows(jid)],
                "approval_transitions": sum(1 for t in tr if t["from_status"] == "WAITING_EVENT"),
                "publications": pubs(jid)})
        print("3 done")

        # 4. approval after cancellation / after timeout
        S["late_approval"] = []
        for _ in range(REPS):
            jid, aid = to_waiting(c)
            c.post(f"/jobs/{jid}/cancel", json={"event_id": f"cx-{uuid.uuid4()}"})
            wait_status(c, jid, "CANCELLED")
            c.post(f"/jobs/{jid}/approve", json={"approval_id": aid})
            time.sleep(0.3)
            S["late_approval"].append({"case": "after_cancel", "job_id": jid, "status": status(jid)["status"],
                                       "outcomes": [e["outcome"] for e in ev_rows(jid)], "publications": pubs(jid)})
            jid, aid = to_waiting(c, deadline_s=3)
            wait_status(c, jid, "TIMED_OUT", timeout=20)
            c.post(f"/jobs/{jid}/approve", json={"approval_id": aid})
            time.sleep(0.3)
            S["late_approval"].append({"case": "after_timeout", "job_id": jid, "status": status(jid)["status"],
                                       "outcomes": [e["outcome"] for e in ev_rows(jid)], "publications": pubs(jid)})
        print("4 done")

        # 5a. approval vs cancel vs (publish) step completion, near-simultaneous, random offsets
        rng = random.Random(42)
        S["race_approve_cancel"] = []
        for k in range(TRIALS):
            jid, aid = to_waiting(c)
            d_a, d_c = rng.uniform(0, 0.08), rng.uniform(0, 0.08)
            barrier = threading.Barrier(2)

            def fire(delay, path, body):
                cl = client(st)
                barrier.wait()
                time.sleep(delay)
                cl.post(path, json=body)
            ts = [threading.Thread(target=fire, args=(d_a, f"/jobs/{jid}/approve", {"approval_id": aid})),
                  threading.Thread(target=fire, args=(d_c, f"/jobs/{jid}/cancel", {"event_id": f"cx-{k}"}))]
            [t.start() for t in ts]
            [t.join() for t in ts]
            wait_status(c, jid, ("SUCCEEDED", "CANCELLED", "FAILED"))
            time.sleep(0.1)
            S["race_approve_cancel"].append(dict(check_approve_cancel_race(jid), job_id=jid, d_a=d_a, d_c=d_c))
        print("5a done")

        # 5b. cancel vs completion of a running step (draft ~0.3 s)
        S["race_cancel_step_completion"] = []
        for k in range(TRIALS):
            jid = c.post("/jobs", json=req(sim={"draft_delay_s": 0.3, "jitter": 0.0})).json()["job_id"]
            row = wait_until(lambda: q("""SELECT started_at FROM calls WHERE job_id=$1 AND step_name='draft' AND kind='llm'""",
                                       U(jid)), timeout=30)
            started = row[0]["started_at"]
            now = q("SELECT clock_timestamp() t")[0]["t"]
            time.sleep(max(0.0, 0.3 - (now - started).total_seconds() + rng.uniform(-0.05, 0.05)))
            c.post(f"/jobs/{jid}/cancel", json={"event_id": f"cs-{k}"})
            wait_status(c, jid, ("CANCELLED", "SUCCEEDED", "FAILED", "WAITING_EVENT"))
            time.sleep(0.1)
            cev = [e for e in ev_rows(jid) if e["type"] == "job.cancel"][0]
            commit = next((t["at"] for t in trans(jid) if t["from_status"] == "RUNNING" and t["step_name"] == "draft"
                           and t["to_status"] == "QUEUED"), None)
            draft_result = q("""SELECT completed_at FROM step_results WHERE job_id=$1 AND step_name='draft'""", U(jid))
            draft_committed = bool(draft_result)
            expected_committed = commit is not None and commit < cev["received_at"]
            S["race_cancel_step_completion"].append({
                "job_id": jid, "final": status(jid)["status"], "cancel_outcome": cev["outcome"],
                "order": "commit<cancel" if expected_committed else "cancel<commit",
                "draft_committed": draft_committed,
                "rule_ok": status(jid)["status"] == "CANCELLED" and draft_committed == expected_committed
                and all(r["completed_at"] < cev["received_at"] for r in draft_result)})
        print("5b done")

        # Cancellation in each state + time until processing stops
        S["cancel_states"] = []
        c.put("/tenants/blocked", json={"max_active": 0})
        for _ in range(REPS):
            # QUEUED: tenant has no execution slots, so the job stays queued
            jid = c.post("/jobs", json=req(tenant="blocked")).json()["job_id"]
            time.sleep(0.2)
            assert status(jid)["status"] == "QUEUED"
            c.post(f"/jobs/{jid}/cancel", json={})
            j = wait_status(c, jid, "CANCELLED")
            S["cancel_states"].append({"from": "QUEUED", "job_id": jid, "status": j["status"],
                                       "steps_started": len(q("SELECT 1 FROM step_runs WHERE job_id=$1", U(jid)))})
            # RUNNING: cancel during a long (5 s) draft LLM call
            jid = c.post("/jobs", json=req(sim={"draft_delay_s": 5.0})).json()["job_id"]
            wait_until(lambda: q("SELECT 1 FROM calls WHERE job_id=$1 AND step_name='draft' AND outcome IS NULL", U(jid)))
            time.sleep(0.5)
            c.post(f"/jobs/{jid}/cancel", json={})
            wait_status(c, jid, "CANCELLED")
            sr = wait_until(lambda: q("""SELECT finished_at FROM step_runs WHERE job_id=$1 AND step_name='draft'
                                         AND finished_at IS NOT NULL""", U(jid)), timeout=10)
            cev = ev_rows(jid)[0]
            time.sleep(0.5)
            later = q("SELECT count(*) n FROM step_runs WHERE job_id=$1 AND started_at > $2", U(jid), cev["received_at"])
            call = q("SELECT outcome FROM calls WHERE job_id=$1 AND step_name='draft'", U(jid))
            S["cancel_states"].append({
                "from": "RUNNING", "job_id": jid, "status": status(jid)["status"],
                "event_to_cancelled_s": (cev["processed_at"] - cev["received_at"]).total_seconds(),
                "event_to_processing_stopped_s": (sr[0]["finished_at"] - cev["received_at"]).total_seconds(),
                "steps_started_after_cancel": later[0]["n"], "inflight_call_outcome": call[0]["outcome"]})
            # WAITING_EVENT
            jid, aid = to_waiting(c)
            c.post(f"/jobs/{jid}/cancel", json={})
            j = wait_status(c, jid, "CANCELLED")
            S["cancel_states"].append({"from": "WAITING_EVENT", "job_id": jid, "status": j["status"]})
        print("cancel done")

        # 7. rejection -> re-draft -> new approval_id (old one is stale) -> approve; and rejection with no revisions left
        S["rejection"] = []
        for _ in range(REPS):
            jid, aid1 = to_waiting(c)
            c.post(f"/jobs/{jid}/reject", json={"approval_id": aid1, "comment": "Add a section on Q4 staffing risk."})

            def new_request():
                j = c.get(f"/jobs/{jid}").json()
                ok = j["status"] == "WAITING_EVENT" and j["approval_request"]["approval_id"] != aid1
                return j if ok else None
            j2 = wait_until(new_request, timeout=30)
            aid2 = j2["approval_request"]["approval_id"]
            c.post(f"/jobs/{jid}/approve", json={"approval_id": aid1, "event_id": f"stale-{uuid.uuid4()}"})
            time.sleep(0.2)
            c.post(f"/jobs/{jid}/approve", json={"approval_id": aid2})
            j = wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            S["rejection"].append({"case": "reject_then_approve", "job_id": jid, "status": j["status"],
                                   "draft_version_on_second_request": j2["approval_request"]["draft_version"],
                                   "new_approval_id": aid2 != aid1,
                                   "outcomes": [e["outcome"] for e in ev_rows(jid)], "publications": pubs(jid)})
            jid, aid1 = to_waiting(c)
            c.post(f"/jobs/{jid}/reject", json={"approval_id": aid1, "comment": "no"})
            j2 = wait_until(new_request, timeout=30)
            c.post(f"/jobs/{jid}/reject", json={"approval_id": j2["approval_request"]["approval_id"], "comment": "still no"})
            j = wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            S["rejection"].append({"case": "rejected_twice", "job_id": jid, "status": j["status"],
                                   "reason": j["terminal_reason"], "publications": pubs(jid)})
        print("7 done")

        # 8. approval delivered in an inappropriate state (job RUNNING, no approval requested yet)
        S["invalid_state_event"] = []
        for _ in range(REPS):
            jid = c.post("/jobs", json=req(sim={"draft_delay_s": 1.0})).json()["job_id"]
            wait_until(lambda: q("SELECT 1 FROM calls WHERE job_id=$1 AND step_name='draft' AND outcome IS NULL", U(jid)))
            c.post(f"/jobs/{jid}/approve", json={"approval_id": str(uuid.uuid4()), "event_id": f"early-{uuid.uuid4()}"})
            j = wait_status(c, jid, "WAITING_EVENT")
            c.post(f"/jobs/{jid}/approve", json={"approval_id": j["approval_request"]["approval_id"]})
            j = wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            S["invalid_state_event"].append({"job_id": jid, "status": j["status"],
                                             "outcomes": [e["outcome"] for e in ev_rows(jid)]})
        print("8 done")

        # 9. deadline expires while the job is still queued (deadline covers queue time)
        S["deadline_in_queue"] = []
        for _ in range(REPS):
            jid = c.post("/jobs", json=req(tenant="blocked", deadline_s=2)).json()["job_id"]
            j = wait_status(c, jid, ("TIMED_OUT",), timeout=15)
            s_ = status(jid)
            S["deadline_in_queue"].append({"job_id": jid, "status": j["status"], "reason": s_["terminal_reason"],
                                           "steps_started": len(q("SELECT 1 FROM step_runs WHERE job_id=$1", U(jid))),
                                           "timeout_lateness_s": (s_["finished_at"] - s_["deadline_at"]).total_seconds()})
        print("9 done")

        # 6. worker restarts while waiting
        S["restart_while_waiting"] = []
        for _ in range(3):
            # 6a: wait state + correlation survive; approval after restart completes the job
            jid, aid = to_waiting(c)
            before = q("SELECT status, approval_id, deadline_at FROM jobs WHERE job_id=$1", U(jid))[0]
            st.kill("w1")
            time.sleep(1.5)
            during = q("SELECT status, approval_id, deadline_at FROM jobs WHERE job_id=$1", U(jid))[0]
            st.start_worker("w1")
            r = c.post(f"/jobs/{jid}/approve", json={"approval_id": aid})
            j = wait_status(c, jid, ("SUCCEEDED", "FAILED"))
            S["restart_while_waiting"].append({"case": "approve_after_restart", "job_id": jid, "status": j["status"],
                                               "state_preserved": before == during, "publications": pubs(jid)})
            # 6b: deadline passes while the worker is down -> enforced right after restart
            jid, aid = to_waiting(c, deadline_s=3)
            st.kill("w1")
            dl = status(jid)["deadline_at"]
            wait_until(lambda: q("SELECT clock_timestamp() > $1 AS x", dl)[0]["x"], timeout=10)
            time.sleep(1.0)
            down_status = status(jid)["status"]
            st.start_worker("w1")
            ready = q("SELECT ready_at FROM worker_incarnations WHERE worker_id='w1' ORDER BY id DESC LIMIT 1")[0]["ready_at"]
            wait_status(c, jid, ("TIMED_OUT",), timeout=10)
            s = status(jid)
            S["restart_while_waiting"].append({"case": "deadline_while_down", "job_id": jid, "status": s["status"],
                                               "status_while_down": down_status,
                                               "timeout_after_ready_s": (s["finished_at"] - ready).total_seconds()})
            # 6c: approval received (durably) before the deadline while the worker is down; processed after
            jid, aid = to_waiting(c, deadline_s=4)
            st.kill("w1")
            r = c.post(f"/jobs/{jid}/approve", json={"approval_id": aid})
            dl = status(jid)["deadline_at"]
            wait_until(lambda: q("SELECT clock_timestamp() > $1 AS x", dl)[0]["x"], timeout=10)
            time.sleep(0.5)
            st.start_worker("w1")
            j = wait_status(c, jid, ("SUCCEEDED", "TIMED_OUT", "FAILED"))
            e = ev_rows(jid)[0]
            S["restart_while_waiting"].append({"case": "approval_received_before_deadline_processed_after",
                                               "job_id": jid, "status": j["status"], "event_outcome": e["outcome"],
                                               "received_before_deadline": e["received_at"] < dl,
                                               "processed_after_deadline": e["processed_at"] > dl,
                                               "publications": pubs(jid)})
        print("6 done")

    # ---------------- metrics over the whole run
    # Latency is measured with a live worker; events submitted while all workers were down (scenario 6)
    # are reported separately.
    down = [U(r["job_id"]) for r in S["restart_while_waiting"] if r["case"] != "approve_after_restart"]
    lat = q("""SELECT e.type, extract(epoch FROM t.at - e.received_at) AS s FROM events e
               JOIN transitions t ON t.event_id = e.event_id WHERE e.outcome='applied' AND e.job_id <> ALL($1::uuid[])""", down)
    nonapplied = q("""SELECT outcome, count(*) n FROM events WHERE outcome <> 'applied' GROUP BY 1""")
    out["metrics"] = {
        "event_to_transition_s": {
            "n": len(lat), "p50": pct([float(r["s"]) for r in lat], 50), "p95": pct([float(r["s"]) for r in lat], 95),
            "max": max(float(r["s"]) for r in lat),
            "by_type": {t: {"n": len(v), "p50": pct(v, 50), "p95": pct(v, 95)} for t in {r["type"] for r in lat}
                        for v in [[float(r["s"]) for r in lat if r["type"] == t]]}},
        "duplicate_receipts": q("SELECT count(*) n FROM event_receipts WHERE duplicate")[0]["n"],
        "events_not_applied_by_outcome": {r["outcome"]: r["n"] for r in nonapplied},
        "transitions_from_terminal": q("""SELECT count(*) n FROM transitions
                                          WHERE from_status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')""")[0]["n"],
        "invalid_transition_pairs": q("""SELECT count(*) n FROM transitions WHERE from_status IS NOT NULL AND
             (from_status, to_status) NOT IN (('QUEUED','RUNNING'),('QUEUED','CANCELLED'),('QUEUED','TIMED_OUT'),
             ('QUEUED','FAILED'),('RUNNING','QUEUED'),('RUNNING','WAITING_EVENT'),('RUNNING','SUCCEEDED'),
             ('RUNNING','FAILED'),('RUNNING','CANCELLED'),('RUNNING','TIMED_OUT'),('WAITING_EVENT','QUEUED'),
             ('WAITING_EVENT','FAILED'),('WAITING_EVENT','CANCELLED'),('WAITING_EVENT','TIMED_OUT'))""")[0]["n"],
        "jobs_with_multiple_terminal_transitions": q("""SELECT count(*) n FROM (SELECT job_id FROM transitions
             WHERE to_status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT') GROUP BY job_id HAVING count(*) > 1) x""")[0]["n"],
        "guard_trigger_rejections_in_logs": sum(
            f.read_text(errors="ignore").count("invalid transition") + f.read_text(errors="ignore").count("cannot be modified")
            for f in LOGS.glob("p2-*.log")),
        "duplicate_publications": q("""SELECT coalesce(sum(n-1),0) n FROM (SELECT job_id, count(*) n FROM pub.publications
                                       GROUP BY job_id) x""")[0]["n"],
    }
    save("part2_lifecycle", out)
    return out


if __name__ == "__main__":
    run()
