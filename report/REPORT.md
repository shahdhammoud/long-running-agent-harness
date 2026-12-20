# Report: long-running agent jobs on a durable, event-driven harness

All numbers below come from `results/*.json`, produced by the scripts in `experiments/`. The
complete generated tables are in [`tables.md`](tables.md) (`experiments/analyze.py`). Results with
the **real model** and with the **simulator** are reported separately.

## Summary

* **Stack:** the "your choice" option, a custom event-driven runtime whose only infrastructure is PostgreSQL. The justification, and how durable state, redelivery, recovery and workload control are provided, is in §A below (and README §1).
* **Recovery (Part 1)**
  * 50 runs (10 scenarios × 5): kills between steps, during LLM calls and during tool calls, lost acknowledgements, transient errors.
  * Every job reached the expected terminal state without manual intervention, and no persisted step ever ran again.
  * With the idempotency key: 0 duplicate publications in 40 publishing runs, 10 of them with a lost acknowledgement. Without the key, 5 of 5 lost-ack runs duplicated.
  * A restarted worker resumes in 0.34–0.42 s (p50). A different worker takes over after lease expiry (≈4.1 s).
  * A crash during an LLM or tool call costs exactly one repeated call of that step, recorded as `uncertain`.
* **Lifecycle (Part 2)**
  * 12 scenarios, including rejection → re-draft with a new `approval_id`, stale and wrong-state approvals, and a deadline in the queue.
  * 0 rule violations in 60 adversarial race trials, after fixing a READ COMMITTED race that the experiment itself exposed.
  * 0 changes to terminal states, 0 invalid transitions, 0 duplicate publications.
  * Event → transition latency is 24.8 ms p50 / 36.6 ms p95. Cancel → in-flight work stopped takes 45 ms p50.
* **Scheduling (Part 3)**
  * Limits held in all 9 runs.
  * Fair queueing cut light users' p95 wait from 45–52 s (FIFO) to 7–19 s, with 0 rejections and 0 timeouts for them.
  * The cost lands on the overloading user, plus an 18 % throughput loss from the hard per-user cap. The work-conserving variant recovers about 70 % of that loss.
  * With weights 3:2:1 the measured shares were 49.8 / 33.8 / 16.4 %. Priority aging completed a starved low-priority job at 43 s instead of 92 s.
* **Real model:** the full lifecycle ran against the course Qwen server, including a SIGKILL during a real LLM call. A separate judge model scored both reports 5/5.
* **Verification:** 26 automated tests; a requirement-by-requirement traceability matrix with evidence is in §B.

## 0. Environment

| item | value |
|---|---|
| machine | Intel i7-12650H, 16 logical cores, 15 GiB RAM, Linux 7.0 (laptop) |
| software | Python 3.12.3; PostgreSQL 16.16 (`postgres:16-alpine` in Docker, `fsync=on`, `synchronous_commit=on`) |
| processes | API (uvicorn), test publication service (uvicorn), 1–2 worker processes; all on one host |
| failure detection | `LEASE_TTL_S=5`, `HEARTBEAT_S=1`, `SWEEP_INTERVAL_S=0.25`, `POLL_INTERVAL_S=0.2` (+ LISTEN/NOTIFY) |
| real LLM | course server, OpenAI-compatible endpoint, model `qwen3.8`, thinking disabled (`chat_template_kwargs.enable_thinking=false`). Price 0 USD (free course server). |
| judge (quality check only) | `openai/gpt-4.1-mini` via OpenRouter, $0.40 / $1.60 per 1M tokens in / out |
| simulator | `harness/llm.py:SimLLM` + `harness/tools.py`: seeded delays, token counts ≈ chars/4, injectable faults |

---

## A. Stack choice and justification

**Choice:** the "your choice" option, a custom event-driven runtime on **PostgreSQL 16**. The job
table is the work queue, row locks serialize transitions, leases with heartbeats detect failures,
and `LISTEN/NOTIFY` provides wake-ups. There is no broker and no workflow engine.

**Why not FastStream + RabbitMQ.** FastStream is not a durable workflow engine; we would have built
state, recovery, timers and dedup anyway, *plus*:

* **A dual write.** The state update goes to PostgreSQL and the next message to RabbitMQ. That needs a transactional outbox and a relay, which can itself re-publish, so consumers need dedup.
* **Ack-timeout tuning** against LLM calls of unpredictable length.
* **A delayed-message mechanism** for backoff and deadlines.
* **A global-view dispatcher** for per-user caps and weighted fairness, which per-queue consumers do not have.

Our design removes the dual write entirely: the state update *is* the next work item, in one commit.

**Why not Temporal.** Temporal would give durable execution, timers and activity retries out of
the box. But:

* it requires deterministic workflow code and a heavy server (Temporal + its database);
* it does not provide per-user weighted fair scheduling or admission control (we would still write a scheduler);
* signals are not deduplicated by business `event_id`;
* most importantly for this assignment, it hides *how* recovery, dedup and ordering work. The grading asks us to demonstrate exactly those mechanisms.

**What we gain:**

* Every guarantee is one SQL predicate under one lock: fencing by `lease_token`, PK on `step_results`, PK on `event_id`, transition trigger, cap and queue counts inside the claim/admission transaction.
* Each guarantee is directly testable. The experiments found three real bugs, all fixed with regression tests:
  * a READ COMMITTED race;
  * an approval-after-outage deadline case;
  * a DDL deadlock when a worker joins a loaded system.
* Minimal infrastructure to reproduce (one DB container).

**What it costs:**

* We own the lease/sweeper/scheduler code.
* One Postgres primary is the throughput ceiling and the single point of failure (§6).
* Timers need at least one live worker.

At this workload's scale (claims ≈1 ms, steps 0.1–10 s) throughput is not a constraint.

| Required property | How it is provided |
|---|---|
| **Durable state** | `jobs` (status, `next_step`, attempt, agent `context`, lease, `approval_id`, `deadline_at`), `step_results(job_id, step_seq)`, `events`, `transitions`, `calls`. `fsync=on`, `synchronous_commit=on`; workers are stateless. |
| **Redelivery** | Runnable = `status='QUEUED' AND ready_at<=now()`. A claim is a lease (TTL 5 s, heartbeat 1 s). Expired leases are re-queued by the sweeper (every 0.25 s) and count as a failed attempt. Late results are rejected by the fencing token. |
| **Recovery** | A restart with the same `WORKER_ID` reclaims its own leases immediately (0.34–0.42 s to resume); another worker takes over after the TTL (≈4.1 s). The job resumes at `next_step` with its persisted context. In-flight calls are marked `uncertain`. |
| **Workload control** | `MAX_ACTIVE_STEPS`, `MAX_ACTIVE_PER_TENANT` (counted in the serialized claim), `MAX_QUEUED[_PER_TENANT]` (429 + `Retry-After`), weighted fair queueing + priority aging. Waiting jobs hold no slot. |

**Message delivery settings** (required "for any stack"): see README §1.3 for the full table (channel → delivery guarantee → settings).

---

## 1. Real-model runs (`experiments/real_llm_run.py`)

| run | status | wall s | LLM calls | tool calls | repeated LLM calls | uncertain calls | tokens in / out | extra tokens from recovery (est.) | publications | worker ready → resumed |
|---|---|---|---|---|---|---|---|---|---|---|
| clean run, `approval=auto` | SUCCEEDED | 14.9 | 12 | 6 | 0 | 0 | 3790 / 1403 | 0 | 1 | – |
| SIGKILL during the real `draft` call, `approval=none`, restart after 2 s | SUCCEEDED | 17.6 | 12 | 6 | 1 | 1 | 3080 / 1334 | ≈1394 (one draft call) | 1 | 0.42 s |

The two runs differ in approval mode on purpose: run 1 exercises the full approval path (`auto`), run 2 isolates recovery (`none`, no approval wait), so their wall times and token counts are not directly comparable.

**What the agent did.** In the clean run:

* The LLM chose `read_doc` five times, picking the documents in its own order: incidents, operations, finance, survey, roadmap.
* The harness then forced `write_draft` ("all documents read").
* In `auto` mode the LLM's review decision asked for human approval. Approval was granted through the API, and the report was published once.

**What the kill did.** The SIGKILL left the in-flight draft request with `calls.outcome = 'uncertain'`.

* The model server may have generated the answer, but nobody received it.
* The restarted worker (same `WORKER_ID`) reclaimed the lease at startup and re-ran **only** the `draft` step. Its 12 earlier steps were already persisted.
* Recovery cost one extra draft call (≈1.4k tokens, $0 on the course server; ≈$0.0013 at the judge model's prices (804 in × $0.40/M + 590 out × $1.60/M), for scale).

**Quality.** A different model (`gpt-4.1-mini`) scored both reports 5/5 for faithfulness, coverage
and structure, with no unsupported claims (`results/judge_reports.json`, judge cost $0.0011).

> **Practical note.** The course proxy caches responses for identical prompts. Retries then
> "succeeded" in ~30 ms without real model work. Every LLM request now carries a nonce
> (`[request <job>/<step_seq>/<attempt>]`), so each attempt is a real call and recovery cost is
> measured honestly.

---

## 2. Part 1 — surviving restarts (simulator, 5 repetitions per scenario)

**Job shape.** `max_docs=3` gives 11 steps:

* `fetch_docs`
* 4 × `agent_decide` and 3 × `read_doc`
* `draft` (2 s)
* `review_decide`
* `publish`

The LLM simulator takes 0.3 s per call and the document tool 0.1 s.

| scenario | final status | completion p50 / p95 s | ready → resumed p50 s | kill → loss detected p50 s | repeated LLM / tool / publish calls | uncertain calls | persisted steps re-run | publications (duplicates) | extra tokens |
|---|---|---|---|---|---|---|---|---|---|
| baseline (no failure) | 5× SUCCEEDED | 5.79 / 5.87 | – | – | 0 / 0 / 0 | 0 | 0 | 5 (0) | 0 |
| worker exits right after committing `draft`; restart (same id) after 1 s | 5× SUCCEEDED | 7.81 / 8.50 | **0.34** | – | 0 / 0 / 0 | 0 | **0** | 5 (0) | 0 |
| SIGKILL during the `draft` LLM call; same id restarts after 1 s | 5× SUCCEEDED | 8.92 / 9.12 | **0.39** | 1.64 (1 s down + startup) | 5 / 0 / 0 | 5 | 0 | 5 (0) | 3115 (≈623/job) |
| SIGKILL during the `draft` LLM call; a *different* worker takes over | 5× SUCCEEDED | 10.99 / 11.29 | 3.40 | **4.08** (lease expiry) | 5 / 0 / 0 | 5 | 0 | 5 (0) | 3115 |
| SIGKILL during a **tool** call (`get_document`, 2 s); same id restarts | 5× SUCCEEDED | 16.76 / 17.03 | **0.42** | 1.67 | 0 / **5** / 0 | 5 | 0 | 5 (0) | 0 |
| publication committed, ack lost (client timeout 3 s) | 5× SUCCEEDED | 9.10 / 9.47 | – | – | 0 / 0 / 5 | 0 | 0 | **5 (0)** | 0 |
| publication committed, worker SIGKILLed before the ack | 5× SUCCEEDED | 7.30 / 7.88 | – | – | 0 / 0 / 5 | 5 | 0 | **5 (0)** | 0 |
| *counterfactual:* lost ack, no idempotency key | 5× SUCCEEDED | 9.29 / 9.51 | – | – | 0 / 0 / 5 | 0 | 0 | **10 (5)** | 0 |
| `draft` fails transiently twice, then succeeds | 5× SUCCEEDED | 7.31 / 7.51 | – | – | 10 failed / 0 / 0 | 0 | 0 | 5 (0) | 0 |
| `draft` always fails transiently | 5× **FAILED** | 4.97 / 5.22 | – | – | 10 failed / 0 / 0 | 0 | 0 | 0 | 0 |

"Repeated calls" count calls for the same `(job, step_seq)` beyond the first. "10 failed" means
the 2 failed attempts per job; these returned an error, so they consumed no tokens. In the tool
scenario all its steps use the slow tool, so the baseline-relative completion time is larger.

Completion-time overhead vs. baseline (p50):

| scenario | overhead | what it consists of |
|---|---|---|
| kill between steps | +2.0 s | 1 s of injected downtime + process start + 0.34 s to resume |
| kill during LLM call, same id | +3.1 s | adds the re-run 2 s draft |
| kill during LLM call, other worker | +5.2 s | adds lease expiry |
| lost ack | +3.3 s | the 3 s publish timeout + backoff |

The exhausted job's terminal reason is
`step draft exhausted 3/3 attempts; last error: TransientError: injected transient error (attempt 3)`.
The observed gaps between attempts were 0.62 s and 0.84–1.26 s: backoff of 0.5 s·2^(n-1) ±20 % jitter,
plus claim latency.

**Cost of recovery.** Each crash during a call costs exactly one repeated call of that step:

| | extra cost per crash |
|---|---|
| simulated `draft` | ≈623 tokens |
| real `qwen3.8` `draft` | ≈1.4k tokens; $0 on the course server, ≈$0.0013 at gpt-4.1-mini prices for scale |

Crashes between steps and lost acknowledgements cost **0** extra LLM calls.

**Correlated logs.** `report/trace_example.txt` (from `scripts/trace_job.py`) shows the timeline of
a lost-worker job and a lost-ack job across API, workers and the publication service. Every line
carries job, `step#seq`, attempt, worker and `event_id`. Example: `w1 draft#8 att=1 step start` →
`job requeued after worker loss` → `w2 draft#8 att=2 step start` → `publication created` (once).

### How each scenario works

* **Terminated between steps.**
  * The step result, the new agent context and `status=QUEUED, next_step=review_decide` are one commit.
  * After the crash the job is simply a runnable row. The restarted worker claimed it 0.34 s (p50) after it reported ready; that time is process warm-up plus first poll.
  * The `draft` step ran exactly once in all 5 runs (`step_runs`, `calls`).
* **Terminated during an LLM call.**
  * The `calls` row is written *before* the request. After the crash it is marked `uncertain`: we cannot know whether the server finished the generation.
  * The step is retried under its retry policy, and the dead attempt counts toward `max_attempts`, so a crash-looping step still terminates.
  * Detection: immediate if the same `WORKER_ID` restarts (it reclaims its previous incarnation's leases at startup), otherwise after `LEASE_TTL_S` (5 s, measured 4.1 s p50 because the last heartbeat preceded the kill). The same holds for tool calls: the interrupted `get_document` call is repeated once per crash.
* **Side effect done, ack lost.**
  * The publication service committed the publication on attempt 1 and then never answered in time.
  * Attempt 2 carries the same key `publish:<job_id>`, so the service returns the *same* `publication_id` with `replayed=true`.
  * `pub.requests` shows `created` followed by `replayed` in every run, with 0 duplicate publications.
  * Without the key (counterfactual), every run produced a duplicate publication.
* **Repeated transient errors.** Retries are bounded, with exponential backoff and jitter. When attempts run out, the job reaches `FAILED` with an explicit reason.

### Guarantees achieved (and their limits)

* **Exactly once:**
  * The *effect* of each step on the job state: a fenced commit (`lease_token`) plus the `step_results` primary key.
  * The *logical publication*: idempotency key + unique constraint in the service.
  * 0 duplicates in 40 publishing runs with keys (10 with a lost acknowledgement). 5 duplicates in 5 lost-ack runs without keys.
* **At least once:** LLM and tool calls. A repeated LLM call is *repeated computation*, not a duplicate side effect. Its cost is bounded by `max_attempts` per step and by the job's token budget.
* **Uncertain outcomes are explicit:** `calls.outcome='uncertain'` for calls in flight when a worker died, and `'aborted'` for calls abandoned on a timeout or cancel.
* **Not guaranteed:**
  * A *non-idempotent* external service (see the counterfactual) cannot be protected by the harness alone.
  * A side effect performed by an LLM provider (billing) cannot be undone.

---

## 3. Part 2 — event-driven lifecycle (simulator; 10 repetitions, 30 race trials)

| # | scenario | result |
|---|---|---|
| 1 | approval arrives on time | 10/10 SUCCEEDED, 10 publications |
| 2 | approval never arrives (deadline 4 s) | 10/10 TIMED_OUT, "deadline … passed while waiting for approval". Timeout applied 0.11 s p50 / 0.31 s max after `deadline_at`. |
| 3 | same approval delivered 5× concurrently, then a 2nd logical approval and a late redelivery | 70 receipts, **50 rejected by `event_id`**, exactly **1** WAITING→QUEUED transition per job, 1 publication per job. The extra logical approval → `ignored_terminal`. |
| 4 | approval after cancel (10) / after timeout (10) | states stay CANCELLED / TIMED_OUT; late approvals → `ignored_terminal`; 0 publications |
| 5a | approve ∥ cancel fired together (random offsets 0–80 ms), competing with the publish step | interleavings seen: cancel first ×17, approve→cancel→publish-claim ×11, approve→publish-claim→cancel ×2. Final: 28 CANCELLED, 2 SUCCEEDED (cancel → `too_late_commit_point`). **0/30 rule violations.** |
| 5b | cancel timed to coincide with completion of a running `draft` step | cancel before the commit ×17 (draft result discarded), commit before the cancel ×13 (result kept, next state cancelled). All 30 CANCELLED, **0/30 violations**, no step result committed after a cancel's receipt. |
| 6a | worker killed while the job waits; restart; approve | state, `approval_id` and `deadline_at` identical before/after; 3/3 SUCCEEDED |
| 6b | deadline passes while the *only* worker is down | job stays WAITING_EVENT while no process is alive; TIMED_OUT **0.39 s** after the worker is ready |
| 6c | approval received (durably) before the deadline while workers are down, processed after it | 3/3 SUCCEEDED: the event takes effect at its receipt time |
| 7 | **rejection** with a comment → re-draft → new approval request → approve; and rejected twice | 10/10 re-drafted (`draft_version` 2) with a **new `approval_id`**. An approval using the old id → `stale_approval` (correlation), the new id → SUCCEEDED. Rejected twice (`MAX_REVISIONS=1`) → 10/10 FAILED "draft rejected by reviewer". 10 publications in total. |
| 8 | approval delivered while the job is RUNNING (no approval requested yet) | 10/10 → `invalid_state` (no effect); the job later asked for approval normally and SUCCEEDED |
| 9 | deadline expires while the job is still QUEUED (user has no slot) | 10/10 TIMED_OUT "… passed in queue", 0 steps started, applied 0.08 s p50 after `deadline_at`. The deadline covers queue time. |

### Cancellation (10 per state)

All 30 cancels (from QUEUED, RUNNING and WAITING_EVENT) ended CANCELLED, with 0 publications.
For cancels while RUNNING (a 5 s `draft` call in flight):

| metric | p50 | p95 | max |
|---|---|---|---|
| cancel received → state `CANCELLED` | 0.022 s | 0.115 s | 0.188 s |
| cancel received → in-flight step actually stopped (task cancelled, call `aborted`) | **0.045 s** | 0.141 s | 0.213 s |

No step was started after a cancel's receipt.

### Event metrics (live workers; scenario 6 reported separately above)

| event → state transition latency | n | p50 | p95 | max |
|---|---|---|---|---|
| all applied events | 184 | **24.8 ms** | **36.6 ms** | 435 ms |
| `approval.granted` | 56 | 22.8 ms | 101.1 ms | |
| `approval.rejected` | 30 | 23.2 ms | 32.3 ms | |
| `job.cancel` | 98 | 26.3 ms | 35.0 ms | |

| counter | value |
|---|---|
| duplicate deliveries rejected by `event_id` | 50 |
| events received but not applied: `ignored_terminal` (late after cancel/timeout/success) | 47 |
| events received but not applied: `stale_approval` (old `approval_id`) | 10 |
| events received but not applied: `invalid_state` (approval while RUNNING) | 10 |
| events received but not applied: `too_late_commit_point` | 2 |
| transitions out of a terminal state | **0** |
| transitions outside the allowed table | **0** |
| jobs with more than one terminal transition | **0** |
| guard-trigger rejections (invalid transitions attempted) | **0** |
| duplicate publications | **0** |

The latency is dominated by the event loop: wake on `NOTIFY`, one transaction per job. The p95
tail of approvals comes from events that arrive while the same job's row is locked by a
step-commit transaction.

### The race rule, and a bug the experiment found

**The rule** (implemented in `harness/engine.py`, enforced with row locks):

1. Every transition of a job happens under its row lock, and terminal states are absorbing (DB trigger).
2. Effective times:
   * an external event takes effect at its durable receipt;
   * the deadline at `deadline_at`;
   * a step result at its commit.
3. Pending events of a job are applied in receipt order, and before any new step of that job is launched.
4. After the commit point (publish claimed), cancel and deadline no longer apply.

**The bug.** The first full run of experiment 5a showed **1 violation in 30 trials**. The claim
query filtered out jobs with pending events, but under READ COMMITTED its snapshot is taken
*before* the row lock. A cancel that committed in that microsecond window was invisible, so the
publish step (the commit point) was claimed although the cancel had been received first.

**The fix.** Re-check for pending events in a new statement *after* acquiring the lock. The same
re-check was added to the deadline sweeper. The rerun had 0/30 violations, and the regression test
`test_cancel_racing_approval_follows_receipt_order` passes.

The same run also exposed that an approval received before the deadline during a worker outage was
applied but then timed out. Such an approval now moves the job straight to the commit point.

### Cancellation boundaries

* **When new steps stop:** immediately. The CANCELLED state is committed under the row lock, and the claim query never selects a cancelled job.
* **What happens to the in-flight call:** the worker gets `NOTIFY revoked` and cancels the asyncio task (45 ms p50). A failed heartbeat (≤1 s) is the fallback. The HTTP request is abandoned and the `calls` row is set to `aborted`.
* **What happens to a late result:** it fails the lease-token check and is discarded (`step_runs.status='discarded'`).
* **Compensation:** none is needed. No external side effect happens before the commit point; the report row and the publication are both written inside `publish`. After the commit point a cancel is reported as `too_late_commit_point`, and the job completes.
* **Tokens already spent:** an LLM generation the server already started is paid for anyway. This is recorded, not compensated.
* **Edge case — publish exhausts its retries after the side effect.** If every `publish` attempt loses its acknowledgement (6 attempts), the job ends FAILED although the publication may exist. The outcome is *uncertain*, not wrong: the idempotency key makes any later retry a replay, and `GET /publications?job_id=…` on the publication service resolves it. An automatic reconcile step is not implemented.
* **Edge case — deadline after the commit point.** Once `publish` is claimed the deadline no longer cancels the job, so it can overrun its deadline by at most the publish retry budget (6 × 3 s timeout + backoff ≈ 37 s). This is deliberate: aborting mid-publication would leave the side effect uncertain.

---

## 4. Part 3 — backpressure and fair scheduling (simulator)

### Setup (`experiments/part3_load.py`)

**Resources** (identical for every policy):

* 2 worker processes × 4 executor slots;
* `MAX_ACTIVE_STEPS=4` (global);
* `MAX_ACTIVE_PER_TENANT=2`;
* admission limits: `MAX_QUEUED=60` jobs queued or running in total, `MAX_QUEUED_PER_TENANT=40`.

**Job classes** (simulated; each job is 7 steps):

| class | total work | longest step | deadline | share of jobs |
|---|---|---|---|---|
| short | ≈1 s | 0.3 s draft | 60 s | 70 % |
| long | ≈9.5 s | 5 s draft | 180 s | 30 % |

10 % of jobs need approval; the generator approves 3 s after the request.

**Arrivals** (Poisson; user A submits ≈60 % of all jobs):

| phase | duration | arrival rate (jobs/s) | load vs. capacity |
|---|---|---|---|
| steady | 90 s | A 0.30, B/C/D 0.12 each | ≈60 % |
| burst | 40 s | A 2.40, B/C/D 0.25 each | ≈280 % |
| recovery | 60 s | A 0.10, B/C/D 0.12 each | |

**Policies**, each run 3× with seeds 101, 102, 103. The seed fully determines the arrival stream,
so all policies see identical input.

* **`fifo`** — one shared queue ordered by job creation time; no per-user isolation (only the global limit).
* **`fair`** — weighted fair queueing across users plus a **hard** per-user cap of 2 concurrent steps.
  * The next step goes to the user with the smallest virtual time. Each dispatch charges an estimate of the user's step duration (EWMA) / weight, corrected with the measured duration at completion.
  * A user that becomes active starts at the current minimum virtual time, so it cannot bank credit while idle.
  * Inside a user: priority + aging (+1 per 10 s of age), so low-priority jobs cannot starve.
* **`fair_wc`** — ablation: the same ordering, but the cap is **work-conserving**. A user may borrow an idle slot above the cap when no other user has runnable work.

### Results (pooled over 3 runs; n = completed jobs)

**Waiting time** = time a job was runnable but not running, summed over all its steps (approval
waiting is excluded). p95 per user and class:

| user / class | fifo p95 (n) | fair p95 (n) | fair_wc p95 (n) |
|---|---|---|---|
| A short (heavy user) | 49.6 s (195) | 49.5 s (109) | 52.7 s (147) |
| A long | 46.3 s (98) | 75.2 s (79) | 68.8 s (84) |
| B short | 46.4 s (74) | **11.1 s** (75) | **9.5 s** (75) |
| B long | 45.2 s (25) | **6.5 s** (26) | **7.9 s** (26) |
| C short | 49.0 s (59) | **13.1 s** (59) | **11.1 s** (59) |
| C long | 45.6 s (25) | **14.1 s** (25) | **9.6 s** (25) |
| D short | 51.5 s (51) | **15.7 s** (54) | **19.2 s** (54) |
| D long | 50.7 s (26) | **15.8 s** (27) | **14.8 s** (27) |

For the light users the medians are 0.2–1.3 s under both fair policies, versus 10–24 s under FIFO.

| per policy (3 runs) | fifo | fair | fair_wc |
|---|---|---|---|
| jobs submitted | 632 | 632 | 632 |
| rejected at admission (429): A / B+C+D | 73 / **6** | 129 / **0** | 116 / **0** |
| timed out (deadline incl. queue time): A / B+C+D | 0 / 0 | **49** / 0 | 19 / 0 |
| succeeded | 553 | 454 | 497 |
| throughput (succeeded / makespan), mean of runs | **0.885 jobs/s** | 0.727 jobs/s | 0.837 jobs/s |
| max active steps (global limit 4) | 4 | 4 | 4 |
| max concurrent steps of one user (cap 2) | 4 | **2** | 4 (borrowing) |
| max queue length (runnable jobs) | 58 | 51 | 51 |
| max age of the oldest unstarted job | 55.2 s | 84.4 s | 72.0 s |
| A's share of step-seconds during contention (burst → queue empty) | 60.8 % | 48.7 % | 51.8 % |
| B / C / D share during contention | 13.9 / 11.5 / 13.9 % | 17.8 / 14.5 / 19.0 % | 17.0 / 12.8 / 18.3 % |

Per-run tables (all 9 runs) are in [`tables.md`](tables.md). Raw samples (queue length, active steps
per user every 0.5 s), per-job and per-step records are in `results/part3/<policy>_<seed>.json`.

![queue length, active steps and oldest job age over time](fig/queue_over_time.png)

![p95 waiting time per user](fig/wait_p95_by_user.png)

![active steps per user over time](fig/active_by_user.png)

### 4.1 Do shares follow the configured weights? Does aging prevent starvation? (`experiments/part3_weights_aging.py`)

**Weights.** Three users were permanently backlogged (40 jobs each, submitted interleaved) with
4 slots. The per-user cap was raised to 4 so that only the weights decide. Share of step-seconds
while all three were backlogged:

| weights | measurement window | W3 share | W2 share | W1 share |
|---|---|---|---|---|
| 3 : 2 : 1 (configured 50.0 / 33.3 / 16.7 %) | 31.6 s | **49.8 %** | **33.8 %** | **16.4 %** |
| 1 : 1 : 1 (control, configured 33.3 % each) | 34.3 s | 33.4 % | 33.3 % | 33.3 % |

Measured shares are within 0.5 percentage points of the configured quotas. The virtual-time
charge (EWMA estimate at dispatch, corrected by the measured duration at completion) tracks
actual service.

**Priority aging (starvation protection).** One user, one execution slot. A priority-0 job is
submitted first, then a 40 s stream of 75 priority-9 jobs arrives at about 1.4× the capacity.

| | low-priority job completed after | priority-9 jobs completed before it | stream ended after |
|---|---|---|---|
| aging on (+1 priority per 2 s of age) | **43.4 s** | 34 of 75 | 40.4 s |
| aging off (`AGING_S_PER_PRIORITY=1e9`) | **92.5 s** | **75 of 75** (starved until the backlog drained) | 40.5 s |

Without aging, the low-priority job (whose first step ran before the stream started) got no
further step until every high-priority job was done. With aging, its effective priority overtook
the newer high-priority work, and it finished while 41 high-priority jobs were still pending. In
the multi-user case, starvation *across* users is prevented by virtual time (§4 Interpretation).

### Interpretation

* **Bounded resources.**
  * In all 9 runs, the number of concurrently executing steps never exceeded 4. Under `fair` no user ever had more than 2, as computed from the recorded step intervals.
  * Admission bounded accepted work: at most 58 runnable jobs.
  * Excess load was rejected with an observable `429 {"error": "rejected_tenant_queue" | "rejected_global_queue"}` + `Retry-After`, and logged in `admissions`.
  * Jobs waiting for approval (up to 4 at a time) held no slot. Active steps stayed at the limit while they waited.
* **FIFO couples everyone to the heavy user.**
  * During A's burst the shared queue fills with A's jobs, and B/C/D wait as long as A: about 45–52 s p95, against 1–10 s of actual work.
  * Light users are even rejected (6 times) once A's burst fills the *global* queue.
  * A gets 60 % of the capacity during contention.
  * FIFO maximizes throughput and minimizes the worst-case age: no job timed out, and nothing waits longer than the queue drain time.
* **Fair scheduling isolates light users.**
  * Their p95 wait falls by 2.7–7×, and the medians are 0.2–1.3 s (sub-second for short jobs).
  * None of their jobs were rejected or timed out.
  * Under max-min fairness a user that asks for less than its share gets everything it asks for. B/C/D never had enough demand to use their share, so the heavy user received the remainder (≈49–52 %, not a quarter).
  * **The cost lands entirely on the user causing the overload:** A's long-job waits grow, 19–49 of A's jobs hit their deadline, and more of A's jobs are rejected (its own queue stays full longer).
* **Hard cap vs. work-conserving.**
  * With the hard cap of 2, slots sit idle whenever only A has runnable work (dips below 4 active steps in the middle chart). That is the main reason for `fair`'s lower throughput (−18 % vs. FIFO) and its 49 timeouts.
  * `fair_wc` lets A borrow idle slots. It recovers about 70 % of the lost throughput (0.837 vs 0.727 and 0.885 jobs/s), cuts A's timeouts from 49 to 19, and keeps the light users' waits in the same range (8–19 s vs 7–16 s p95).
  * The price of borrowing: a borrowed slot can hold a long step (up to 5 s) that a light user's newly arrived step must then wait for, because we never preempt.
  * We keep the hard cap as the default because the assignment requires a per-user concurrency limit. `fair_wc` is the better choice when utilization matters more than strict isolation.
* **No starvation.**
  * The oldest-job age is bounded in every policy (≤85 s), and A kept getting ≈half of the capacity throughout the burst.
  * Within a user, priority aging adds +1 per 10 s; across users, virtual time cannot run ahead indefinitely. Together these guarantee every runnable job is eventually selected.
  * Under *sustained* overload the deadline (60 s for short jobs) converts excessive waiting into explicit `TIMED_OUT`, rather than letting work queue forever.
* **Step-boundary scheduling limits short-job latency.**
  * Steps are not preempted, so a newly runnable short step can wait up to the remaining duration of the longest running step (5 s here). This repeats at each of its 7 steps whenever all slots are busy.
  * This is why light users' short jobs still show p95 waits of 10–19 s under the fair policies, although their medians are ~0.2 s.
  * Shorter steps, a reserved slot for short work, or preemptive cancellation of long steps (with their retry cost) would reduce this tail.
* **Threats to this comparison.**
  * *Confound:* `fifo` has no per-user cap while `fair` has both a cap and WFQ ordering, so `fifo` vs `fair` mixes two effects. `fair_wc` (WFQ ordering, cap only when others are waiting) partly separates them: its light-user waits are in the same range as `fair`, so the isolation comes mainly from the ordering, while the throughput loss comes mainly from the hard cap.
  * *Survivorship:* wait percentiles are over *completed* jobs. Counting A's timed-out short jobs as waiting until their 60 s deadline (censored), A's short-job p95 rises from 49.5 → 60.0 s under `fair` (n 109 → 158) and 52.7 → 60.0 s under `fair_wc` (n 147 → 166) — computed by `analyze.py`, table "Survivorship check" in `tables.md`. The long class and B/C/D are unchanged (no timeouts). The conclusion holds; A's true tail is worse than the uncensored table suggests.
  * *Small cells:* some cells have n ≈ 25 completed jobs; their p95 is essentially the maximum and should be read as indicative only.
* **Variance.** Seeds produce different arrival streams: 191–224 jobs per run, and seed 103 carried the most work (645 step-seconds under FIFO, against 548 and 621). Per-run values are in `tables.md`. The throughput ranking (`fifo` > `fair_wc` > `fair`) is the same for all three seeds, but with three runs per policy this is an observation, not a significance test.


---

## 5. Answers to the required questions

**Where is job state stored?**
In PostgreSQL, and only there:

* `jobs`: status, next step, attempt, context/agent memory, lease, approval correlation, deadline, counters;
* `step_results`: persisted outputs;
* `step_runs`: attempts;
* `events` / `event_receipts`: the inbox;
* `transitions`: the audit log;
* `calls`: external calls, including uncertain ones;
* `reports`, `admissions`, `tenants` (fair-share state).

Workers keep nothing durable in memory.

**What happens if a failure occurs between a state update and publication of the next event?**
This window does not exist. The "next event" is the job row becoming runnable (`status='QUEUED'`,
`next_step`, `ready_at`), and it is written in the *same transaction* as the state update and step
result. `NOTIFY` is transactional (delivered only after commit) and is only a wake-up hint. If it
is lost, or the process dies right after commit, the 200 ms poll and the sweeper find the row.
Possible failure points:

| failure | consequence |
|---|---|
| before the commit | the step re-runs (at-least-once computation) |
| after the commit | the next step is runnable |

There is no outbox relay and no broker, so there is no dual write.

**Which operations may be repeated, and how do you limit the consequences of retries?**

* **LLM calls and tool calls (reads) may repeat.** A step whose worker died, timed out, or failed transiently is re-executed. Limits:
  * per-step `max_attempts` (a lost worker counts as an attempt);
  * exponential backoff with jitter;
  * per-step timeouts capped by the remaining deadline;
  * a job token budget and `MAX_AGENT_STEPS`.
  Measured cost: one repeated draft call per crash during a call (≈620 sim tokens, ≈1.4k real tokens).
* **Persisted steps are never repeated** (fenced commit + `step_results` PK).
* **Publication may be *requested* more than once, but happens once:** stable idempotency key, unique constraint in the service, `409` if the key is reused with a different payload.
* **The report row** is an idempotent upsert keyed by `job_id`.
* **Job creation** is idempotent per `(tenant_id, idempotency_key)`, also under 10 concurrent requests (test).
* **Events** are deduplicated by `event_id`.

**How do you resolve races between cancellation, deadline expiry, and completion?**
With the single rule in section 3: row-lock linearization, effective times (receipt / deadline /
commit), and a commit point at `publish`. Measured: 0 violations in 60 adversarial race trials,
0 transitions out of terminal states, and 0 duplicate publications.

**What ensures fairness, and what happens during sustained overload?**
The scheduler (`engine.claim`) is one serialized transaction that decides which step runs next.

* **What enforces fairness:**
  * The global limit (`MAX_ACTIVE_STEPS`) and the per-user cap (`MAX_ACTIVE_PER_TENANT`).
  * Weighted fair queueing across users. A user's virtual time advances by its measured service / weight, and a returning user starts at the current minimum.
  * Priority aging inside a user.
  * Admission limits per user and in total.
* **Measured effect:** light users' p95 wait dropped from 45–52 s (FIFO) to 7–19 s, with 0 rejections and 0 timeouts for them. The heavy user still received ≈half the capacity during contention, so it was not starved.
* **Under sustained overload:**
  * Admission control rejects new jobs with `429` and `Retry-After`, first for the user whose own queue is full (`rejected_tenant_queue`), so other users stay admitted.
  * Admitted jobs that cannot be served before their deadline end in `TIMED_OUT`, so queues stay bounded and the outcome is explicit.
  * Both costs land on the overloading user (A: 32–35 % rejected, 19–49 timed out; B/C/D: none).
* **The trade-off:** lower throughput with a hard cap (non-work-conserving) versus weaker isolation when idle slots are lent (`fair_wc`).

**Which guarantees come from the infrastructure, and which do you implement in application code?**

* **From PostgreSQL:**
  * atomic, durable commits (fsync);
  * row locks and `SKIP LOCKED`;
  * advisory locks (serialized scheduling/admission decisions);
  * unique constraints (idempotency keys, `event_id`, `step_results`);
  * transactional `NOTIFY`;
  * the trigger that enforces the transition table;
  * one shared clock (`clock_timestamp()`).
* **In application code:**
  * the step decomposition and what is persisted;
  * lease/heartbeat failure detection, fencing tokens, and reclaim on restart;
  * retry classification and policy;
  * event ordering and outcome rules;
  * the race rule and commit point;
  * deadline enforcement;
  * scheduling policy and admission control;
  * idempotency keys towards external services;
  * accounting of uncertain calls.

  Neither component gives exactly-once *external* effects on its own: that needs the receiving
  service's cooperation (idempotency key), as the counterfactual shows.

---

## B. Requirements traceability (requirement → implementation → evidence)

| Requirement (task file) | Implementation | Evidence |
|---|---|---|
| Choose and justify a stack; explain durable state, redelivery, recovery, workload control | Custom runtime on PostgreSQL | §A, README §1.1–1.2 |
| Pin dependencies, document message delivery settings | `requirements.txt`, `requirements-lock.txt` (transitive), `pyproject.toml`, `postgres:16-alpine` | §A, README §1.3 |
| Scenario: accept job → tools → LLM draft → approval → save + publish | `harness/steps.py` | §1 real runs; README §3 |
| Agent chooses its next action at ≥1 step | `agent_decide` (read_doc vs draft), `review_decide` (approval vs complete) | real run decisions (§1) |
| Bound steps and resource use | `MAX_AGENT_STEPS`, hard token budget, `max_docs`, `MAX_REVISIONS`, attempts, timeouts, deadline (≤19 steps/job) | README §3; `test_token_budget_is_a_hard_limit` |
| ≥1 real-LLM run; real vs simulated reported separately | `experiments/real_llm_run.py` | §1 (real), §2–4 (sim) |
| `job_id`, `tenant_id`, creation time, deadline; explicit priorities/limits | `jobs` columns; defaults in README §7 | `GET /jobs/{id}`, `report/cli_demo.txt` |
| State and step results survive restarts | `jobs`, `step_results`; stateless workers | §2 (0 persisted steps re-run in 50 runs) |
| Events: `event_id`, `job_id`, type, payload; format + rules in README | `events` table, `POST /jobs/{id}/events` | README §5; `test_event_body_job_id_must_match_url` |
| Idempotent job creation | `UNIQUE(tenant_id, idempotency_key)` + request hash | `test_idempotent_job_creation` (10 concurrent), `cli_demo.txt` |
| Create / status / event / cancel operations | HTTP API + `scripts/cli.py` | `report/cli_demo.txt` |
| Logs correlating job, step, attempt, event | JSON logs; `scripts/trace_job.py` | `report/trace_example.txt` |
| No secrets in the repo | `.env` git-ignored, `.env.example` | `git ls-files` |
| **P1** steps + persisted results | 6 step types; one commit per step | README §3 table |
| **P1** timeouts, attempts, delays; transient vs permanent | `config.py` policies; `llm.classify_http` | README §3; §2 transient rows |
| **P1** idempotent external side effect | `harness/pubsvc.py` (Idempotency-Key, `409` on mismatch) | §2 lost-ack rows; `test_lost_ack_does_not_duplicate_publication` |
| **P1** completed op, lost ack | `drop_ack` fault (timeout) and kill before the ack | §2: 10 runs, 0 duplicates; counterfactual 5/5 duplicates |
| **P1** automatic resume, no manual change | reclaim-on-start, lease expiry | §2; `test_resume_after_*` |
| **P1** 4 required experiments | `experiments/part1_recovery.py` | §2 table (tool-call and counterfactual added) |
| **P1** metrics: resume time, completion with/without failure, repeated calls, duplicates, extra tokens/cost | `calls`, `step_runs`, `worker_incarnations` | §2 tables, cost paragraph |
| **P1** repeated computation vs duplicate side effect; scoped exactly-once claims | | §2 "Guarantees achieved" |
| **P2** waiting survives restarts and holds no slot | `WAITING_EVENT` holds no lease | §3 rows 6a–6c; `test_waiting_job_holds_no_execution_slot`, `test_wait_survives_restart` |
| **P2** approve/reject via external interface; correlation via `approval_id` | `/approve`, `/reject`, `approval.*` events | §3 rows 1, 7; `test_rejection_redrafts_with_new_approval_id` |
| **P2** event dedup; events in inappropriate state | PK `event_id`; outcomes `invalid_state`, `stale_approval`, `ignored_terminal` | §3 rows 3, 4, 8; counters table |
| **P2** deadline incl. queue and approval time | sweeper + claim filter + receipt-time rule | §3 rows 2, 6b, 9 |
| **P2** cancel while queued / running / waiting | `job.cancel` event, revoke notify | §3 cancellation table; `test_cancel_in_each_state[*]` |
| **P2** race-resolution rule | row lock + effective times + commit point | README §5; §3 rows 5a/5b (0/60 violations); `test_cancel_racing_approval_follows_receipt_order` |
| **P2** 6 required experiments | `experiments/part2_lifecycle.py` | §3 rows 1–6 (+7–9) |
| **P2** cancellation boundaries | | §3 "Cancellation boundaries" |
| **P2** metrics: latency p50/p95, dup/late events, invalid transitions, stop time | | §3 metric tables |
| **P3** global + per-user concurrency limits | `engine.claim` | §4 (max 4 global, 2 per user in all `fair` runs); `test_concurrency_limits_respected` |
| **P3** bounded admission with observable rejection | `engine.create_job` → 429 | §4 rejection table; `test_admission_limit_rejects_with_429` |
| **P3** fair policy; priorities with anti-starvation | WFQ (virtual time) + aging | §4; §4.1 weights + aging experiment; `test_fair_scheduler_does_not_starve_light_tenant` |
| **P3** comparison with shared FIFO, same resources and input | `SCHED_POLICY=fifo` | §4 tables and charts |
| **P3** approval-waiting jobs hold no slot | | §4 (active steps at the limit while jobs wait); test above |
| **P3** ≥3 users, 2 classes, 3 phases, a heavy user, ≥3 seeded runs per policy, n reported | `experiments/part3_load.py` (4 users, seeds 101–103) | §4 setup and tables |
| **P3** all six metric groups | | §4 tables, `fig/*.png` |
| **P3** step-boundary limitation explained | | §4 interpretation |
| Deliverables: README, scripts, automated checks, report with environment, raw data, charts | | README §7; `tests/` (26); `results/`; this report |
| The six report questions | | §5 |

## 6. Limitations and threats to validity

* **Bugs found by the experiments (all fixed, each with a regression test):**
  * READ COMMITTED snapshot race between a cancel and a claim (§3), test `test_cancel_racing_approval_follows_receipt_order`.
  * An approval received before the deadline during an outage was still timed out (§3), test `test_approval_received_before_deadline_is_honoured_after_worker_outage`.
  * Workers ran schema DDL at startup. A worker joining a loaded system deadlocked on the trigger's `ACCESS EXCLUSIVE` lock (found by the weights experiment). DDL is now applied only when the schema is missing; test `test_worker_can_join_a_busy_system`.

  Results in this report were produced after the respective fixes. The Part 3 FIFO/fair/fair_wc
  runs were re-run on the final code (`git_commit` in each result file's `environment` block).
* **One load run was replaced.** In the first `fair_wc` seed-103 run the host stalled: simulated steps
  that take at most 6 s took up to 18 s, and one lease expired although its worker was alive (the job
  recovered by itself). No other run has a step above 6.5 s. That run was repeated once with the same
  seed and no such steps. The original is kept in `results/part3_stalled/`; it had a throughput of
  0.665 instead of 0.741 jobs/s, below `fair` for that seed (0.702).
* **Replication of Parts 1–2 and §4.1 on the final code.** The tables in §2, §3 and §4.1 come from the
  first measurement. All three experiments were repeated from a clean clone (commit `aa2d292`, separate
  databases, run side by side; `results/replication/`). Every guarantee held again: the same final states
  in all scenarios, 0 duplicate publications in 40 keyed runs and 5 in 5 without the key, 0 persisted
  steps re-run, 0/60 race violations, 0 invalid transitions. Timings were close but not identical:
  resume after restart 0.36–0.51 s p50 (first run 0.34–0.42 s), event latency 22.7 / 38.6 ms p50 / p95
  (24.8 / 36.6 ms), weight shares 49.8 / 33.2 / 17.0 % (49.8 / 33.8 / 16.4 %).
* **Fixes made after the experiments (from an independent review; covered by tests; Part 3 was measured with them, Parts 1–2 were replicated with them, see above):**
  * an `event_id` reused for a *different* job is now rejected with `409` instead of being reported as a duplicate (`test_event_id_reused_for_other_job_is_rejected`); no experiment reused ids across jobs;
  * a tenant whose only job is re-queued by an approval now starts at the virtual-time floor, like a new job (before, it could briefly jump ahead after a long approval wait; in Part 3 approval waits were short, so the effect on the measured shares is negligible);
  * the heartbeat now survives transient DB errors (it previously stopped on the first error, which made the lease expire: wasted work, never a wrong result);
  * the report write is fenced by `lease_token` like every other write (it was idempotent, so harmless).
* **Admission does not count jobs waiting for approval.** `MAX_QUEUED[_PER_TENANT]` bounds QUEUED + RUNNING jobs. WAITING_EVENT jobs hold no slot and no memory beyond their row, and each is bounded in time by its deadline, but their *number* is bounded only by arrival rate × deadline. A `MAX_WAITING` limit would close this; it was not needed at this scale (≤4 waiting at once in Part 3).

* **Single PostgreSQL primary.** It is a single point of failure, and its throughput bounds the harness. Scheduling decisions are serialized by an advisory lock: fine for LLM-bound steps (claims take ~1 ms), not for millions of tiny tasks. HA would need streaming replication and failover; the guarantees hold as long as committed transactions survive.
* **Timers need a live process.** Deadlines and lease expiry are enforced by worker sweepers. If *all* workers are down, a deadline is applied right after the first worker starts (0.39 s measured). The decision is still correct, because receipt times are durable.
* **Clock.** All timing decisions use the DB clock. Measured latencies mix DB time and client wall time on the same host only.
* **Lease TTL trade-off.** 5 s means up to ~5 s of extra latency when a *different* worker must take over. A shorter TTL detects loss faster but risks false expiry during long GC/network pauses. Fencing makes false expiry safe (the stale result is discarded), only wasteful.
* **Simulated load.** The Part 3 numbers come from the simulator on one laptop. Absolute throughput says nothing about a real model's latency distribution. The *relative* behaviour of the policies is the result.
* **Step-boundary scheduling.** A running long step is never preempted (see Part 3).
* **Brief physical overlap after cancel or false lease expiry.** Slots are counted from job state. When a step is revoked (cancel) or its lease falsely expires, the slot is freed immediately, while the old HTTP call may still run for up to ~45 ms (cancel) or until the next failed heartbeat (≤1 s). For that window the *physical* number of running calls can exceed the limit by one per affected step. Correctness is unaffected (fencing discards the stale result); only the resource bound is soft for that window.
* **Uncertain LLM calls** cost tokens that are never reported by the server. They are estimated from the successful retry, so the numbers above are estimates.
* **Development constraint.** PyPI was unreachable from the development machine; the virtualenv was assembled from a local cache with the exact versions pinned in `requirements.txt` (full transitive set in `requirements-lock.txt`). Later, a clean clone installed from PyPI with `pip install -r requirements.txt` passed all 26 tests.
