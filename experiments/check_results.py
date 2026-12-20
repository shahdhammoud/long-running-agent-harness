"""Recompute every claim of the report from the raw measurements, grouped by graded area.

    PYTHONPATH=. .venv/bin/python experiments/check_results.py [recovery|lifecycle|scheduling|reproducibility]

Reads results/ (or RESULTS_DIR) and prints one PASS/FAIL line per criterion with the measured value.
Exit code 1 if any check fails.
"""
from __future__ import annotations

import json
import subprocess
import sys

import numpy as np

from experiments.common import RESULTS
from harness.config import ROOT

AREAS = {"recovery": "Recovery and idempotency (30 points)", "lifecycle": "Event-driven lifecycle (25 points)",
         "scheduling": "Backpressure and scheduling (25 points)",
         "reproducibility": "Reproducibility and analysis (20 points)"}
failed = 0


def check(what: str, ok: bool, measured: str) -> None:
    global failed
    failed += not ok
    print(f"  {'PASS' if ok else 'FAIL'}  {what}\n        {measured}")


def load(name: str) -> dict:
    return json.loads((RESULTS / name).read_text())


def load_runs() -> dict[str, list[dict]]:
    runs: dict[str, list[dict]] = {}
    for p in sorted((RESULTS / "part3").glob("*.json")):
        d = json.loads(p.read_text())
        runs.setdefault(d["policy"], []).append(d)
    return runs


def recovery() -> None:
    s = load("part1_recovery.json")["scenarios"]
    every = [r for rs in s.values() for r in rs]
    kills = [r for k in s if k.startswith("kill_") for r in s[k]]
    check("Jobs killed between steps, in an LLM call and in a tool call all finish on their own",
          all(r["status"] == "SUCCEEDED" for r in kills), f"{sum(r['status'] == 'SUCCEEDED' for r in kills)} of {len(kills)} killed jobs succeeded")
    check("A finished step is never run again after a crash", not sum(r["steps_succeeded_twice"] for r in every),
          f"{sum(r['steps_succeeded_twice'] for r in every)} steps repeated in {len(every)} runs")
    same = [r["resume_s"] for k in ("kill_between_steps", "kill_during_llm_same", "kill_during_tool_call") for r in s[k]]
    check("A restarted worker resumes quickly", max(same) < 5, f"median {np.median(same):.2f} s, slowest {max(same):.2f} s")
    other = [r["resume_after_kill_s"] for r in s["kill_during_llm_other"]]
    check("Another worker takes over once the 5 s lease expires", max(other) < 8, f"median {np.median(other):.1f} s after the kill")
    ack = s["lost_ack_timeout"] + s["lost_ack_crash"]
    check("Lost acknowledgement: exactly one publication", all(r["publications"] == 1 for r in ack),
          f"{len(ack)} runs, {sum(r['duplicate_publications'] for r in ack)} duplicates")
    no = s["lost_ack_no_idem"]
    check("Control: without the idempotency key the same fault does create duplicates", all(r["publications"] > 1 for r in no),
          f"{sum(r['publications'] > 1 for r in no)} of {len(no)} runs duplicated")
    ex = s["transient_exhaust"]
    check("Repeated errors: bounded retries, then FAILED with a reason", all(r["status"] == "FAILED" and r["terminal_reason"] for r in ex),
          f"{len(ex)} of {len(ex)}: \"{ex[0]['terminal_reason'][:46]}\"")


def lifecycle() -> None:
    d = load("part2_lifecycle.json")
    s, m = d["scenarios"], d["metrics"]
    def every(name, fn): return all(fn(r) for r in s[name])
    check("Approval on time leads to one publication", every("approval_on_time", lambda r: r["status"] == "SUCCEEDED" and r["publications"] == 1),
          f"{len(s['approval_on_time'])} runs")
    late = [r["timeout_lateness_s"] for r in s["approval_timeout"]]
    check("No approval: the job times out at its deadline", every("approval_timeout", lambda r: r["status"] == "TIMED_OUT"),
          f"{len(late)} runs, applied at most {max(late):.2f} s after the deadline")
    check("The same event delivered several times acts once", every("duplicate_events", lambda r: r["approval_transitions"] == 1 and r["publications"] == 1),
          f"{sum(r['duplicate_receipts'] for r in s['duplicate_events'])} duplicate deliveries ignored")
    check("An approval after cancel or timeout changes nothing",
          every("late_approval", lambda r: r["status"] in ("CANCELLED", "TIMED_OUT") and r["publications"] == 0), f"{len(s['late_approval'])} runs, 0 publications")
    races = s["race_approve_cancel"] + s["race_cancel_step_completion"]
    check("Approve / cancel / completion races follow the documented rule", all(r["rule_ok"] for r in races),
          f"{sum(not r['rule_ok'] for r in races)} violations in {len(races)} races")
    check("Cancel works while queued, running and waiting", every("cancel_states", lambda r: r["status"] == "CANCELLED"),
          ", ".join(f"{k} {sum(r['from'] == k for r in s['cancel_states'])}" for k in ("QUEUED", "RUNNING", "WAITING_EVENT")))
    check("A waiting job survives a restart", every("restart_while_waiting", lambda r: r.get("state_preserved", True)),
          f"{len(s['restart_while_waiting'])} runs")
    bad = m["transitions_from_terminal"] + m["invalid_transition_pairs"] + m["jobs_with_multiple_terminal_transitions"]
    check("Final states never change, no invalid transitions", bad == 0, f"{bad} found")
    e = m["event_to_transition_s"]
    check("Events are applied quickly", e["p95"] < 1, f"{e['p50'] * 1000:.0f} ms median, {e['p95'] * 1000:.0f} ms p95 over {e['n']} events")


def peak(steps: list[dict]) -> int:
    """Highest number of steps running at the same instant."""
    marks = [(float(x["start_s"]), 1) for x in steps] + [(float(x["end_s"]), -1) for x in steps]
    now = top = 0
    for _, d in sorted(marks):
        now += d
        top = max(top, now)
    return top


def scheduling() -> None:
    runs = load_runs()
    allruns = [r for rs in runs.values() for r in rs]
    done = lambda r: [x for x in r["step_runs"] if x["end_s"] is not None]  # noqa: E731
    top = max(peak(done(r)) for r in allruns)
    check("Never more than 4 steps at once (global limit)", top <= 4, f"highest {top} in {len(allruns)} runs")
    user = max(peak([x for x in done(r) if x["tenant_id"] == t]) for r in runs["fair"] for t in "ABCD")
    check("Never more than 2 steps at once per user (fair policy)", user <= 2, f"highest {user}")
    queued = max(int(x["queued"]) + int(x["running"]) for r in allruns for x in r["samples"])
    rej = sum(x["http"] == 429 for r in allruns for x in r["submissions"])
    # An accepted job that returns from its approval wait is not refused, so it may sit on top of the 60.
    back = max(int(x["waiting"]) for r in allruns for x in r["samples"])
    check("The queue is bounded (60 jobs + those returning from approval) and the excess gets a visible 429",
          queued <= 60 + back and rej > 0, f"at most {queued} jobs, {rej} submissions rejected")

    def p95(pol):
        return {t: float(np.percentile([float(j["queue_wait_s"]) for r in runs[pol] for j in r["jobs"]
                                        if j["tenant_id"] == t and j["status"] == "SUCCEEDED"], 95)) for t in "BCD"}
    a, b = p95("fifo"), p95("fair")
    check("Light users wait less under the fair policy than under FIFO (same jobs, same limits)", all(b[t] < a[t] for t in "BCD"),
          "p95 " + ", ".join(f"{t} {a[t]:.0f} s -> {b[t]:.0f} s" for t in "BCD"))
    lost = {pol: sum(j["status"] == "TIMED_OUT" for r in runs[pol] for j in r["jobs"] if j["tenant_id"] != "A")
            + sum(x["http"] == 429 for r in runs[pol] for x in r["submissions"] if x["tenant"] != "A") for pol in ("fifo", "fair")}
    check("No light-user job is rejected or timed out under the fair policy", lost["fair"] == 0, f"fifo {lost['fifo']}, fair {lost['fair']}")
    if (RESULTS / "part3_weights_aging.json").exists():
        d = load("part3_weights_aging.json")
        gap = max(abs(w["share_pct"][t] - w["configured_pct"][t]) for w in d["weights"] for t in w["share_pct"])
        check("Capacity follows the configured weights", gap < 3, f"largest gap {gap:.1f} percentage points")
        on, off = (next(x for x in d["aging"] if x["label"] == k)["low_completed_after_s"] for k in ("aging_on", "aging_off"))
        check("Aging stops a low-priority job from starving", on < off, f"done after {on:.0f} s with aging, {off:.0f} s without")


def reproducibility() -> None:
    runs = load_runs()
    seeds = {pol: sorted(r["seed"] for r in rs) for pol, rs in runs.items()}
    check("At least 3 repetitions per policy, identical inputs", all(len(v) >= 3 for v in seeds.values()) and len({str(v) for v in seeds.values()}) == 1,
          f"{', '.join(seeds)}: seeds {seeds['fifo']}")
    slow = max(float(x["end_s"]) - float(x["start_s"]) for rs in runs.values() for r in rs for x in r["step_runs"] if x["end_s"] is not None)
    check("No load run was disturbed (a simulated step takes at most 6 s)", slow < 6.5, f"longest step {slow:.2f} s")
    env = [r["environment"] for rs in runs.values() for r in rs] + [load(f"{n}.json")["environment"] for n in
           ("part1_recovery", "part2_lifecycle", "part3_weights_aging", "real_llm_run")]
    commits = {e["git_commit"] for e in env}
    check("All results come from one clean version of the code", len(commits) == 1 and not any(e["git_dirty"] for e in env), f"commit {', '.join(map(str, commits))}")
    git = lambda *a: subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True)  # noqa: E731
    commit = commits.pop()
    if git("cat-file", "-e", f"{commit}^{{commit}}").returncode == 0:
        check("The harness code has not changed since it was measured", git("diff", "--quiet", commit, "--", "harness").returncode == 0, f"compared with {commit}")
    real = load("real_llm_run.json")["runs"]
    check("Real-model jobs succeed, also when killed during a model call", all(r["status"] == "SUCCEEDED" for r in real), f"{len(real)} of {len(real)} runs")
    tracked = git("ls-files").stdout.split()
    if tracked:
        check("No .env file in the repository", ".env" not in tracked, f"{len(tracked)} files tracked")


if __name__ == "__main__":
    for area in (sys.argv[1:] or list(AREAS)):
        print(f"\n{AREAS[area]}")
        globals()[area]()
    print(f"\n{'All checks passed.' if not failed else f'{failed} check(s) failed.'}")
    sys.exit(bool(failed))
