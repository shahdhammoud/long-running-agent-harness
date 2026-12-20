"""Turn raw results/*.json into report tables (report/tables.md) and charts (report/fig/*.png).

    PYTHONPATH=. .venv/bin/python experiments/analyze.py
"""
from __future__ import annotations

import json
import os
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

from harness.config import ROOT  # noqa: E402

RES = ROOT / os.environ.get("RESULTS_DIR", "results")
OUT = ROOT / os.environ.get("REPORT_DIR", "report")
FIG = OUT / "fig"
FIG.mkdir(parents=True, exist_ok=True)
md: list[str] = []


def P(xs, p):
    xs = [x for x in xs if x is not None]
    return float(np.percentile(xs, p)) if xs else float("nan")


def f(x, nd=2):
    return "–" if x is None or (isinstance(x, float) and np.isnan(x)) else f"{x:.{nd}f}"


def table(headers, rows):
    md.append("| " + " | ".join(headers) + " |")
    md.append("|" + "|".join("---" for _ in headers) + "|")
    for r in rows:
        md.append("| " + " | ".join(str(c) for c in r) + " |")
    md.append("")


# ============================================================================ real LLM
def real():
    p = RES / "real_llm_run.json"
    if not p.exists():
        return
    d = json.loads(p.read_text())
    md.append("## Real LLM runs (course Qwen server, `qwen3.8`, thinking disabled)\n")
    rows = []
    for r in d["runs"]:
        c = r["calls"]
        rows.append([r["name"], r["status"], f(r["wall_s"], 1), c["calls"]["llm"], c["calls"]["tool"], c["calls"]["publish"],
                     c["repeated_calls"]["llm"], c["outcomes"].get("uncertain", 0), c["tokens_in"], c["tokens_out"],
                     c.get("extra_tokens_est", 0), r.get("publications", 1),
                     f(r.get("worker_ready_to_resume_s"), 3) if r.get("worker_ready_to_resume_s") is not None else "–"])
    table(["run", "status", "wall s", "LLM calls", "tool calls", "publish calls", "repeated LLM", "uncertain calls",
           "tokens in", "tokens out", "extra tokens (est.)", "publications", "ready→resume s"], rows)


# ============================================================================ part 1
def part1():
    p = RES / "part1_recovery.json"
    if not p.exists():
        return
    d = json.loads(p.read_text())
    S = d["scenarios"]
    md.append(f"## Part 1 — recovery (simulated LLM/tools, {d['reps']} repetitions per scenario)\n")
    rows = []
    for name, rs in S.items():
        comp = [r["completion_s"] for r in rs if r["completion_s"] is not None]
        rows.append([
            name, ", ".join(f"{s}×{sum(1 for r in rs if r['status'] == s)}" for s in sorted({r["status"] for r in rs})),
            f(P(comp, 50)), f(P(comp, 95)),
            f(P([r.get("resume_s") for r in rs], 50), 3) if any(r.get("resume_s") is not None for r in rs) else "–",
            f(P([r.get("loss_detected_after_kill_s") for r in rs], 50)) if any(r.get("loss_detected_after_kill_s") is not None for r in rs) else "–",
            sum(r["calls"]["repeated_calls"]["llm"] for r in rs), sum(r["calls"]["repeated_calls"]["tool"] for r in rs),
            sum(r["calls"]["repeated_calls"]["publish"] for r in rs),
            sum(r["calls"]["outcomes"].get("uncertain", 0) for r in rs),
            sum(r["steps_succeeded_twice"] for r in rs),
            sum(r["publications"] for r in rs), sum(r["duplicate_publications"] for r in rs),
            sum(r["calls"].get("extra_tokens_est", 0) for r in rs),
        ])
    table(["scenario", "final status", "completion p50 s", "completion p95 s", "ready→resume p50 s",
           "kill→loss detected p50 s", "repeated LLM calls", "repeated tool calls", "repeated publish calls",
           "uncertain calls", "persisted steps re-executed", "publications", "duplicate publications",
           "extra tokens (sim, est.)"], rows)
    ex = S.get("transient_exhaust", [])
    if ex:
        md.append(f"*transient_exhaust* terminal reason: `{ex[0]['terminal_reason']}`; "
                  f"observed retry gaps (s): {[ [round(g, 2) for g in r['retry_gaps_s']] for r in ex]}\n")
    base = [r["completion_s"] for r in S.get("baseline", [])]
    if base:
        md.append("Completion-time overhead vs. baseline (p50): " + ", ".join(
            f"{n} +{P([r['completion_s'] for r in rs], 50) - P(base, 50):.2f} s" for n, rs in S.items() if n != "baseline") + "\n")


# ============================================================================ part 2
def part2():
    p = RES / "part2_lifecycle.json"
    if not p.exists():
        return
    d = json.loads(p.read_text())
    S, M = d["scenarios"], d["metrics"]
    md.append(f"## Part 2 — event-driven lifecycle (simulated; {d['reps']} reps, {d['trials']} race trials)\n")
    rows = []
    def cnt(rs, key="status"):
        out = defaultdict(int)
        for r in rs:
            out[r.get(key)] += 1
        return ", ".join(f"{k}×{v}" for k, v in sorted(out.items(), key=lambda x: str(x[0])))
    rows.append(["1 approval on time", cnt(S["approval_on_time"]), f"publications={sum(r['publications'] for r in S['approval_on_time'])}"])
    lat = [r["timeout_lateness_s"] for r in S["approval_timeout"]]
    rows.append(["2 approval never arrives", cnt(S["approval_timeout"]),
                 f"timeout lateness after deadline p50={f(P(lat, 50), 3)} s, max={f(max(lat), 3)} s"])
    de = S["duplicate_events"]
    rows.append(["3 duplicate delivery", cnt(de),
                 f"receipts={sum(r['receipts'] for r in de)}, rejected duplicates={sum(r['duplicate_receipts'] for r in de)}, "
                 f"approval transitions/job={sorted({r['approval_transitions'] for r in de})}, publications/job={sorted({r['publications'] for r in de})}"])
    la = S["late_approval"]
    rows.append(["4 approval after cancel/timeout", cnt(la, "case") + " → " + cnt(la),
                 "late event outcomes: " + ", ".join(sorted({o for r in la for o in r["outcomes"]})) + f"; publications={sum(r['publications'] for r in la)}"])
    ra = S["race_approve_cancel"]
    rows.append(["5a approve ∥ cancel ∥ publish completion", cnt(ra, "order") + " → " + cnt(ra, "final"),
                 f"rule violations={sum(not r['rule_ok'] for r in ra)}/{len(ra)}"])
    rb = S["race_cancel_step_completion"]
    rows.append(["5b cancel ∥ step completion", cnt(rb, "order") + " → " + cnt(rb, "final"),
                 f"rule violations={sum(not r['rule_ok'] for r in rb)}/{len(rb)}"])
    rw = S["restart_while_waiting"]
    rows.append(["6 restart while waiting", cnt(rw, "case") + " → " + cnt(rw),
                 "state preserved: " + str(all(r.get("state_preserved", True) for r in rw)) +
                 f"; timeout after restart p50={f(P([r.get('timeout_after_ready_s') for r in rw if r.get('timeout_after_ready_s') is not None], 50), 3)} s"])
    if "rejection" in S:
        rj = S["rejection"]
        rows.append(["7 rejection → re-draft → approve / rejected twice", cnt(rj, "case") + " → " + cnt(rj),
                     "new approval_id after re-draft: " + str(all(r.get("new_approval_id", True) for r in rj)) +
                     "; outcomes: " + ", ".join(sorted({o for r in rj for o in r.get("outcomes", [])})) +
                     f"; draft_version on 2nd request={sorted({r['draft_version_on_second_request'] for r in rj if 'draft_version_on_second_request' in r})}"
                     + f"; publications={sum(r['publications'] for r in rj)}"])
        iv = S["invalid_state_event"]
        rows.append(["8 approval while RUNNING (no request yet)", cnt(iv),
                     "outcomes: " + ", ".join(sorted({o for r in iv for o in r["outcomes"]}))])
        dq = S["deadline_in_queue"]
        rows.append(["9 deadline expires while QUEUED", cnt(dq),
                     f"steps started={sum(r['steps_started'] for r in dq)}; lateness p50={f(P([r['timeout_lateness_s'] for r in dq], 50), 3)} s; reason: `{dq[0]['reason'][-28:]}`"])
    table(["scenario", "outcome", "details"], rows)

    cs = S["cancel_states"]
    run = [r for r in cs if r["from"] == "RUNNING"]
    md.append("**Cancellation** (from QUEUED / RUNNING / WAITING_EVENT): " + cnt(cs, "from") + " → " + cnt(cs) + "\n")
    table(["metric (cancel while RUNNING, n=%d)" % len(run), "p50", "p95", "max"],
          [["cancel event → CANCELLED state (s)", f(P([r["event_to_cancelled_s"] for r in run], 50), 3),
            f(P([r["event_to_cancelled_s"] for r in run], 95), 3), f(max(r["event_to_cancelled_s"] for r in run), 3)],
           ["cancel event → in-flight step actually stopped (s)", f(P([r["event_to_processing_stopped_s"] for r in run], 50), 3),
            f(P([r["event_to_processing_stopped_s"] for r in run], 95), 3), f(max(r["event_to_processing_stopped_s"] for r in run), 3)]])
    md.append(f"Steps started after a cancel: {sum(r['steps_started_after_cancel'] for r in run)}; "
              f"in-flight call outcomes: {sorted({r['inflight_call_outcome'] for r in run})}\n")
    e = M["event_to_transition_s"]
    table(["event → state transition latency", "n", "p50 ms", "p95 ms", "max ms"],
          [["all applied events", e["n"], f(e["p50"] * 1000, 1), f(e["p95"] * 1000, 1), f(e["max"] * 1000, 1)]] +
          [[t, v["n"], f(v["p50"] * 1000, 1), f(v["p95"] * 1000, 1), ""] for t, v in sorted(e["by_type"].items())])
    table(["counter", "value"], [
        ["duplicate deliveries rejected by event_id", M["duplicate_receipts"]],
        *[[f"events not applied: {k}", v] for k, v in sorted(M["events_not_applied_by_outcome"].items())],
        ["transitions out of a terminal state", M["transitions_from_terminal"]],
        ["transitions not in the allowed set", M["invalid_transition_pairs"]],
        ["jobs with >1 terminal transition", M["jobs_with_multiple_terminal_transitions"]],
        ["guard-trigger rejections (logs)", M["guard_trigger_rejections_in_logs"]],
        ["duplicate publications", M["duplicate_publications"]]])


# ============================================================================ part 3
def load_runs():
    runs = defaultdict(list)
    for p in sorted((RES / "part3").glob("*.json")):
        d = json.loads(p.read_text())
        num = ("e2e_s", "first_wait_s", "queue_wait_s", "service_s", "approval_wait_s", "start_s", "end_s", "wait_s")
        for rows in (d["jobs"], d["step_runs"]):
            for r in rows:
                for k in num:
                    if k in r and r[k] is not None:
                        r[k] = float(r[k])
        runs[d["policy"]].append(d)
    return runs


from experiments.part3_load import CLASSES  # noqa: E402


def part3():
    runs = load_runs()
    if not runs:
        return
    pols = [p for p in ("fifo", "fair", "fair_wc") if p in runs]
    any_run = runs[pols[0]][0]
    md.append("## Part 3 — backpressure and fair scheduling (simulated; "
              + ", ".join(f"{p}: seeds {[r['seed'] for r in runs[p]]}" for p in pols) + ")\n")
    md.append("Resources: " + ", ".join(f"{k}={v}" for k, v in any_run["env"].items() if k != "SCHED_POLICY") +
              ". Phases: " + "; ".join(f"{n} {d}s {r}" for n, d, r in any_run["phases"]) + "\n")

    # waiting time by tenant x class (pooled over runs)
    rows = []
    for pol in pols:
        for t in "ABCD":
            for cls in ("short", "long"):
                js = [j for r in runs[pol] for j in r["jobs"] if j["tenant_id"] == t and j["job_class"] == cls
                      and j["status"] == "SUCCEEDED"]
                w = [float(j["queue_wait_s"]) for j in js]
                fw = [float(j["first_wait_s"]) for j in js]
                e2e = [float(j["e2e_s"]) - float(j["approval_wait_s"] or 0) for j in js]
                rows.append([pol, t, cls, len(js), f(P(w, 50)), f(P(w, 95)), f(max(w) if w else None),
                             f(P(fw, 95)), f(P(e2e, 50)), f(P(e2e, 95))])
    md.append("### Waiting time per user and job class (completed jobs, pooled over runs; waiting = total time "
              "runnable but not running, summed over all steps; e2e excludes approval wait)\n")
    table(["policy", "user", "class", "n", "wait p50 s", "wait p95 s", "wait max s", "first-start wait p95 s",
           "e2e p50 s", "e2e p95 s"], rows)

    # survivorship check: count timed-out jobs as waiting until their deadline (right-censored)
    rows = []
    for pol in pols:
        for t in "ABCD":
            for cls in ("short", "long"):
                js = [j for r in runs[pol] for j in r["jobs"] if j["tenant_id"] == t and j["job_class"] == cls]
                ok = [float(j["queue_wait_s"]) for j in js if j["status"] == "SUCCEEDED"]
                to = [j for j in js if j["status"] == "TIMED_OUT"]
                if not to:
                    continue
                dl = float(CLASSES[cls]["deadline_s"])
                cens = ok + [dl] * len(to)
                rows.append([pol, t, cls, len(ok), f(P(ok, 95), 1), len(cens), f(P(cens, 95), 1)])
    md.append("### Survivorship check: wait p95 with timed-out jobs counted at their deadline\n")
    table(["policy", "user", "class", "n completed", "p95 completed only s", "n incl. timed out",
           "p95 censored at deadline s"], rows)

    # per-run summary
    rows = []
    for pol in pols:
        for r in runs[pol]:
            jobs = r["jobs"]
            subs = r["submissions"]
            done = [j for j in jobs if j["status"] == "SUCCEEDED"]
            span = r["drained_s"]
            adm = defaultdict(int)
            for a in r["admissions"]:
                adm[a["outcome"]] += a["n"]
            oldest = max((s["oldest_unstarted_age"] or 0) for s in r["samples"])
            maxq = max(s["queued"] for s in r["samples"])
            maxrun = max(s["running"] for s in r["samples"])
            rows.append([pol, r["seed"], len(subs), adm["accepted"], adm["rejected_tenant_queue"],
                         adm["rejected_global_queue"], len(done),
                         sum(1 for j in jobs if j["status"] == "TIMED_OUT"),
                         sum(1 for j in jobs if j["status"] == "FAILED"),
                         f(len(done) / span, 3), f(span, 0), maxq, maxrun, f(oldest, 1),
                         f(max(float(j["queue_wait_s"]) for j in done), 1)])
    md.append("### Per run\n")
    table(["policy", "seed", "submitted", "accepted", "rejected (tenant queue)", "rejected (global queue)", "succeeded",
           "timed out", "failed", "throughput jobs/s", "makespan s", "max queue", "max active steps",
           "oldest unstarted job age s", "max wait s"], rows)

    # rejections / expirations per tenant
    rows = []
    for pol in pols:
        for t in "ABCD":
            sub = sum(1 for r in runs[pol] for s in r["submissions"] if s["tenant"] == t)
            rej = sum(1 for r in runs[pol] for s in r["submissions"] if s["tenant"] == t and s["http"] == 429)
            to = sum(1 for r in runs[pol] for j in r["jobs"] if j["tenant_id"] == t and j["status"] == "TIMED_OUT")
            ok = sum(1 for r in runs[pol] for j in r["jobs"] if j["tenant_id"] == t and j["status"] == "SUCCEEDED")
            rows.append([pol, t, sub, rej, f(100 * rej / sub, 1) if sub else "–", to, ok])
    md.append("### Cost of the overload policy per user (all runs)\n")
    table(["policy", "user", "submitted", "rejected (429)", "rejected %", "timed out", "succeeded"], rows)

    # share of processed work, during contention window (burst start .. queue empty)
    rows = []
    burst_start = sum(d for n, d, _ in any_run["phases"][:1])
    for pol in pols:
        share_all, share_cont = defaultdict(float), defaultdict(float)
        for r in runs[pol]:
            qs = [s for s in r["samples"] if s["t"] > burst_start]
            end = next((s["t"] for s in qs if s["queued"] == 0 and s["t"] > burst_start + 10), r["drained_s"])
            for sr in r["step_runs"]:
                if sr["end_s"] is None:
                    continue
                d = sr["end_s"] - sr["start_s"]
                share_all[sr["tenant_id"]] += d
                ov = max(0.0, min(sr["end_s"], end) - max(sr["start_s"], burst_start))
                share_cont[sr["tenant_id"]] += ov
        ta, tc = sum(share_all.values()), sum(share_cont.values())
        for t in "ABCD":
            rows.append([pol, t, f(100 * share_all[t] / ta, 1), f(100 * share_cont[t] / tc, 1)])
    md.append("### Share of processed work (step-seconds) by user\n")
    table(["policy", "user", "share overall %", "share during contention (burst start → queue empty) %"], rows)

    # ---- charts
    fig, axes = plt.subplots(len(pols), 1, figsize=(11, 3.4 * len(pols)), sharex=True)
    for ax, pol in zip(np.atleast_1d(axes), pols):
        r = runs[pol][0]
        t = [s["t"] for s in r["samples"]]
        ax.plot(t, [s["queued"] for s in r["samples"]], label="queued (runnable) jobs", color="#3366cc")
        ax.plot(t, [s["running"] for s in r["samples"]], label="active steps", color="#dc3912")
        ax.plot(t, [s["waiting"] for s in r["samples"]], label="waiting for approval", color="#999999", lw=1)
        ax.plot(t, [s["oldest_unstarted_age"] or 0 for s in r["samples"]], label="oldest unstarted job age (s)",
                color="#109618", ls="--", lw=1)
        x0 = 0
        for n, d, _ in r["phases"]:
            ax.axvspan(x0, x0 + d, alpha=0.06 if n != "burst" else 0.15, color="orange")
            ax.text(x0 + 2, ax.get_ylim()[1] * 0.92 if ax.get_ylim()[1] else 1, n, fontsize=8)
            x0 += d
        ax.set_title(f"{pol.upper()} (seed {r['seed']})")
        ax.set_ylabel("count / s")
        ax.legend(fontsize=7, loc="upper right")
    np.atleast_1d(axes)[-1].set_xlabel("time since start (s)")
    fig.tight_layout()
    fig.savefig(FIG / "queue_over_time.png", dpi=120)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(11, 3.6))
    for ax, cls in zip(axes, ("short", "long")):
        x = np.arange(4)
        for k, pol in enumerate(pols):
            vals = [P([float(j["queue_wait_s"]) for r in runs[pol] for j in r["jobs"] if j["tenant_id"] == t
                       and j["job_class"] == cls and j["status"] == "SUCCEEDED"], 95) for t in "ABCD"]
            w = 0.8 / len(pols)
            ax.bar(x + (k - (len(pols) - 1) / 2) * w, vals, w, label=pol, color=["#888888", "#3366cc", "#109618"][k])
        ax.set_xticks(x, list("ABCD"))
        ax.set_title(f"p95 waiting time, {cls} jobs")
        ax.set_ylabel("seconds")
        ax.margins(y=0.25)
        ax.legend(ncol=3, loc="upper right")
    fig.tight_layout()
    fig.savefig(FIG / "wait_p95_by_user.png", dpi=120)
    plt.close(fig)

    fig, axes = plt.subplots(len(pols), 1, figsize=(11, 3.0 * len(pols)), sharex=True)
    for ax, pol in zip(np.atleast_1d(axes), pols):
        r = runs[pol][0]
        t = [s["t"] for s in r["samples"]]
        bottom = np.zeros(len(t))
        for tn, col in zip("ABCD", ["#dc3912", "#3366cc", "#109618", "#ff9900"]):
            v = np.array([s["running_by_tenant"].get(tn, 0) for s in r["samples"]], dtype=float)
            ax.fill_between(t, bottom, bottom + v, step="post", label=f"user {tn}", color=col, alpha=0.7)
            bottom += v
        ax.set_title(f"active steps by user — {pol.upper()} (seed {r['seed']})")
        ax.set_ylim(0, 4.5)
        ax.legend(fontsize=7, loc="upper right", ncol=4)
    np.atleast_1d(axes)[-1].set_xlabel("time since start (s)")
    fig.tight_layout()
    fig.savefig(FIG / "active_by_user.png", dpi=120)
    plt.close(fig)
    md.append("![queue](fig/queue_over_time.png)\n\n![wait](fig/wait_p95_by_user.png)\n\n![active](fig/active_by_user.png)\n")


def weights_aging():
    p = RES / "part3_weights_aging.json"
    if not p.exists():
        return
    d = json.loads(p.read_text())
    md.append("### Part 3 supplement — weights and priority aging\n")
    table(["weights", "window s"] + [f"share {t} %" for t in ("W3", "W2", "W1")] + ["configured %"],
          [[str(r["weights"]), f(r["window_s"], 1)] + [f(r["share_pct"].get(t), 1) for t in ("W3", "W2", "W1")]
           + [" / ".join(f(r["configured_pct"][t], 1) for t in ("W3", "W2", "W1"))] for r in d["weights"]])
    table(["aging s/priority", "low job completed after s", "high jobs done before it", "high jobs submitted",
           "stream ended after s"],
          [[r["aging_s_per_priority"], f(r["low_completed_after_s"], 1), r["high_jobs_completed_before_low"],
            r["high_priority_jobs_submitted"], f(r["stream_ended_after_s"], 1)] for r in d["aging"]])


if __name__ == "__main__":
    real()
    part1()
    part2()
    part3()
    weights_aging()
    (OUT / "tables.md").write_text("<!-- generated by experiments/analyze.py -->\n\n" + "\n".join(md))
    print("\n".join(md))
