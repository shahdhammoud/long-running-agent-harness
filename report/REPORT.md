# Report: long-running agent jobs on a durable, event-driven harness

All numbers below come from `results/*.json`, produced by the scripts in `experiments/`. The
complete generated tables are in [`tables.md`](tables.md) (`experiments/analyze.py`). Results with
the **real model** and with the **simulator** are reported separately.

## Summary

* **Recovery (Part 1)**
  * In 45 crash, lost-ack and transient-error runs, every job reached the expected terminal state without manual intervention.
  * No persisted step ever ran again.
  * With the idempotency key, there were 0 duplicate publications across 35 publishing runs, 10 of them with a lost acknowledgement. Without the key, 5 of 5 lost-ack runs duplicated.
  * A restarted worker resumes in about 0.45 s. A different worker takes over after lease expiry (about 4.1 s).
  * A crash during an LLM call costs one repeated call, which is recorded as `uncertain`.
* **Lifecycle (Part 2)**
  * Approval, deadline, duplicate and late-event scenarios all behave as specified.
  * 0 rule violations in 60 adversarial race trials, after fixing a READ COMMITTED race that the experiment itself exposed.
  * 0 changes to terminal states.
  * Event → transition latency is 25.5 ms p50 / 40 ms p95.
  * Cancel → in-flight work stopped takes 48 ms p50.
* **Scheduling (Part 3)**
  * Limits held in all runs.
  * Fair queueing cut light users' p95 wait from about 45 s (FIFO) to 7–16 s, with 0 rejections and 0 timeouts for them.
  * The cost lands on the overloading user, plus a 16 % throughput loss from the hard per-user cap. The work-conserving variant recovers most of that throughput.
* **Real model**
  * The full lifecycle ran against the course Qwen server, including a SIGKILL during a real LLM call.
  * A separate judge model scored both reports 5/5.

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

## 1. Real-model runs (`experiments/real_llm_run.py`)

| run | status | wall s | LLM calls | tool calls | repeated LLM calls | uncertain calls | tokens in / out | extra tokens from recovery (est.) | publications | worker ready → resumed |
|---|---|---|---|---|---|---|---|---|---|---|
| clean run, `approval=auto` | SUCCEEDED | 14.9 | 12 | 6 | 0 | 0 | 3790 / 1403 | 0 | 1 | – |
| SIGKILL during the real `draft` call, restart after 2 s | SUCCEEDED | 17.6 | 12 | 6 | 1 | 1 | 3080 / 1334 | ≈1394 (one draft call) | 1 | 0.42 s |

**What the agent did.** In the clean run:

* The LLM chose `read_doc` five times, picking the documents in its own order: incidents, operations, finance, survey, roadmap.
* The harness then forced `write_draft` ("all documents read").
* In `auto` mode the LLM's review decision asked for human approval. Approval was granted through the API, and the report was published once.

**What the kill did.** The SIGKILL left the in-flight draft request with `calls.outcome = 'uncertain'`.

* The model server may have generated the answer, but nobody received it.
* The restarted worker (same `WORKER_ID`) reclaimed the lease at startup and re-ran **only** the `draft` step. Its 9 earlier steps were already persisted.
* Recovery cost one extra draft call (≈1.4k tokens, $0 on the course server; ≈$0.0022 at the judge model's prices, for scale).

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
| baseline (no failure) | 5× SUCCEEDED | 5.92 / 6.22 | – | – | 0 / 0 / 0 | 0 | 0 | 5 (0) | 0 |
| worker exits right after committing `draft`; restart (same id) after 1 s | 5× SUCCEEDED | 8.24 / 10.63 | **0.45** | – | 0 / 0 / 0 | 0 | **0** | 5 (0) | 0 |
| SIGKILL during the `draft` LLM call; same id restarts after 1 s | 5× SUCCEEDED | 9.10 / 9.41 | **0.42** | 1.65 (1 s down + startup) | 5 / 0 / 0 | 5 | 0 | 5 (0) | 3115 (≈623/job) |
| SIGKILL during the `draft` LLM call; a *different* worker takes over | 5× SUCCEEDED | 11.35 / 11.45 | 3.49 | **4.14** (lease expiry) | 5 / 0 / 0 | 5 | 0 | 5 (0) | 3115 |
| publication committed, ack lost (client timeout 3 s) | 5× SUCCEEDED | 9.27 / 9.60 | – | – | 0 / 0 / 5 | 0 | 0 | **5 (0)** | 0 |
| publication committed, worker SIGKILLed before the ack | 5× SUCCEEDED | 7.35 / 7.52 | – | – | 0 / 0 / 5 | 5 | 0 | **5 (0)** | 0 |
| *counterfactual:* lost ack, no idempotency key | 5× SUCCEEDED | 9.49 / 9.63 | – | – | 0 / 0 / 5 | 0 | 0 | **10 (5)** | 0 |
| `draft` fails transiently twice, then succeeds | 5× SUCCEEDED | 7.69 / 7.72 | – | – | 10 failed / 0 / 0 | 0 | 0 | 5 (0) | 0 |
| `draft` always fails transiently | 5× **FAILED** | 4.84 / 4.99 | – | – | 10 failed / 0 / 0 | 0 | 0 | 0 | 0 |

Completion-time overhead vs. baseline (p50):

| scenario | overhead | what it consists of |
|---|---|---|
| kill between steps | +2.3 s | 1 s of injected downtime + process start + 0.45 s to resume |
| kill during call, same id | +3.2 s | adds the re-run 2 s draft |
| kill during call, other worker | +5.4 s | adds lease expiry |
| lost ack | +3.4 s | the 3 s publish timeout + backoff |

The exhausted job's terminal reason is
`step draft exhausted 3/3 attempts; last error: TransientError: injected transient error (attempt 3)`.
The observed gaps between attempts were 0.62 s and 1.05–1.26 s: backoff of 0.5 s·2^(n-1) ±20 % jitter,
plus claim latency.

### How each scenario works

* **Terminated between steps.**
  * The step result, the new agent context and `status=QUEUED, next_step=review_decide` are one commit.
  * After the crash the job is simply a runnable row. The restarted worker claimed it 0.45 s after it reported ready; that time is process warm-up plus first poll.
  * The `draft` step ran exactly once in all 5 runs (`step_runs`, `calls`).
* **Terminated during an LLM call.**
  * The `calls` row is written *before* the request. After the crash it is marked `uncertain`: we cannot know whether the server finished the generation.
  * The step is retried under its retry policy, and the dead attempt counts toward `max_attempts`, so a crash-looping step still terminates.
  * Detection: immediate if the same `WORKER_ID` restarts (it reclaims its previous incarnation's leases at startup), otherwise after `LEASE_TTL_S` (5 s, measured 4.1 s p50 because the last heartbeat preceded the kill).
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
  * 0 duplicates in 35 publishing runs with keys (10 with a lost acknowledgement). 5 duplicates in 5 lost-ack runs without keys.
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
| 2 | approval never arrives (deadline 4 s) | 10/10 TIMED_OUT, "deadline … passed while waiting for approval". Timeout applied 0.18 s p50 / 0.34 s max after `deadline_at`. |
| 3 | same approval delivered 5× concurrently, then a 2nd logical approval and a late redelivery | 70 receipts, **50 rejected by `event_id`**, exactly **1** WAITING→QUEUED transition per job, 1 publication per job. The extra logical approval → `ignored_terminal`. |
| 4 | approval after cancel (10) / after timeout (10) | states stay CANCELLED / TIMED_OUT; late approvals → `ignored_terminal`; 0 publications |
| 5a | approve ∥ cancel fired together (random offsets 0–80 ms), competing with the publish step | interleavings seen: cancel first ×19, approve→cancel→publish-claim ×9, approve→publish-claim→cancel ×2. Final: 28 CANCELLED, 2 SUCCEEDED (cancel → `too_late_commit_point`). **0/30 rule violations.** |
| 5b | cancel timed to coincide with completion of a running `draft` step | cancel before the commit ×17 (draft result discarded), commit before the cancel ×13 (result kept, next state cancelled). All 30 CANCELLED, **0/30 violations**, no step result committed after a cancel's receipt. |
| 6a | worker killed while the job waits; restart; approve | state, `approval_id` and `deadline_at` identical before/after; 3/3 SUCCEEDED |
| 6b | deadline passes while the *only* worker is down | job stays WAITING_EVENT while no process is alive; TIMED_OUT **0.37 s** after the worker is ready |
| 6c | approval received (durably) before the deadline while workers are down, processed after it | 3/3 SUCCEEDED: the event takes effect at its receipt time |

### Cancellation (10 per state)

All 30 cancels (from QUEUED, RUNNING and WAITING_EVENT) ended CANCELLED, with 0 publications.
For cancels while RUNNING (a 5 s `draft` call in flight):

| metric | p50 | p95 | max |
|---|---|---|---|
| cancel received → state `CANCELLED` | 0.023 s | 0.171 s | 0.273 s |
| cancel received → in-flight step actually stopped (task cancelled, call `aborted`) | **0.048 s** | 0.196 s | 0.301 s |

No step was started after a cancel's receipt.

### Event metrics (live workers; scenario 6 reported separately above)

| event → state transition latency | n | p50 | p95 | max |
|---|---|---|---|---|
| all applied events | 132 | **25.5 ms** | **40.0 ms** | 478 ms |
| `approval.granted` | 34 | 24.5 ms | 260.8 ms | |
| `job.cancel` | 98 | 25.9 ms | 37.0 ms | |

| counter | value |
|---|---|
| duplicate deliveries rejected by `event_id` | 50 |
| events received but not applied: `ignored_terminal` (late after cancel/timeout/success) | 49 |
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
* **What happens to the in-flight call:** the worker gets `NOTIFY revoked` and cancels the asyncio task (48 ms p50). A failed heartbeat (≤1 s) is the fallback. The HTTP request is abandoned and the `calls` row is set to `aborted`.
* **What happens to a late result:** it fails the lease-token check and is discarded (`step_runs.status='discarded'`).
* **Compensation:** none is needed. No external side effect happens before the commit point; the report row and the publication are both written inside `publish`. After the commit point a cancel is reported as `too_late_commit_point`, and the job completes.
* **Tokens already spent:** an LLM generation the server already started is paid for anyway. This is recorded, not compensated.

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
| A short (heavy user) | 48.4 s (197) | 55.0 s (117) | 54.4 s (150) |
| A long | 45.8 s (96) | 73.6 s (79) | 67.9 s (87) |
| B short | 46.2 s (73) | **11.6 s** (75) | **8.2 s** (75) |
| B long | 44.7 s (25) | **7.4 s** (26) | **6.5 s** (26) |
| C short | 46.7 s (59) | **14.6 s** (59) | **11.3 s** (59) |
| C long | 43.8 s (25) | **13.1 s** (25) | **13.0 s** (25) |
| D short | 49.3 s (50) | **15.9 s** (54) | **14.5 s** (54) |
| D long | 48.5 s (27) | **16.3 s** (27) | **18.7 s** (27) |

For the light users the medians are 0.2–1.7 s under both fair policies, versus 9–23 s under FIFO.

| per policy (3 runs) | fifo | fair | fair_wc |
|---|---|---|---|
| jobs submitted | 632 | 632 | 632 |
| rejected at admission (429): A / B+C+D | 73 / **7** | 124 / **0** | 109 / **0** |
| timed out (deadline incl. queue time): A / B+C+D | 0 / 0 | **46** / 0 | 20 / 0 |
| succeeded | 552 | 462 | 503 |
| throughput (succeeded / makespan), mean of runs | **0.889 jobs/s** | 0.749 jobs/s | 0.851 jobs/s |
| max active steps (global limit 4) | 4 | 4 | 4 |
| max concurrent steps of one user (cap 2) | 4 | **2** | 4 (borrowing) |
| max queue length (runnable jobs) | 57 | 52 | 51 |
| max age of the oldest unstarted job | 52.1 s | 79.0 s | 74.8 s |
| A's share of step-seconds during contention (burst → queue empty) | 60.5 % | 48.5 % | 52.9 % |
| B / C / D share during contention | 13.5 / 11.5 / 14.6 % | 18.0 / 14.5 / 19.0 % | 16.2 / 12.8 / 18.0 % |

Per-run tables (all 9 runs) are in [`tables.md`](tables.md). Raw samples (queue length, active steps
per user every 0.5 s), per-job and per-step records are in `results/part3/<policy>_<seed>.json`.

![queue length, active steps and oldest job age over time](fig/queue_over_time.png)

![p95 waiting time per user](fig/wait_p95_by_user.png)

![active steps per user over time](fig/active_by_user.png)

### Interpretation

* **Bounded resources.**
  * In all 9 runs, the number of concurrently executing steps never exceeded 4. Under `fair` no user ever had more than 2, as computed from the recorded step intervals.
  * Admission bounded accepted work: at most 57 runnable jobs.
  * Excess load was rejected with an observable `429 {"error": "rejected_tenant_queue" | "rejected_global_queue"}` + `Retry-After`, and logged in `admissions`.
  * Jobs waiting for approval (up to 4 at a time) held no slot. Active steps stayed at the limit while they waited.
* **FIFO couples everyone to the heavy user.**
  * During A's burst the shared queue fills with A's jobs, and B/C/D wait as long as A: about 45–49 s p95, against 1–10 s of actual work.
  * Light users are even rejected (7 times) once A's burst fills the *global* queue.
  * A gets 60 % of the capacity during contention.
  * FIFO maximizes throughput and minimizes the worst-case age: no job timed out, and nothing waits longer than the queue drain time.
* **Fair scheduling isolates light users.**
  * Their p95 wait falls by 3–6×, and the medians are sub-second.
  * None of their jobs were rejected or timed out.
  * Under max-min fairness a user that asks for less than its share gets everything it asks for. B/C/D never had enough demand to use their share, so the heavy user received the remainder (≈49–53 %, not a quarter).
  * **The cost lands entirely on the user causing the overload:** A's waits grow, 20–46 of A's jobs hit their deadline, and more of A's jobs are rejected (its own queue stays full longer).
* **Hard cap vs. work-conserving.**
  * With the hard cap of 2, slots sit idle whenever only A has runnable work (dips below 4 active steps in the middle chart). That is the main reason for `fair`'s lower throughput (−16 % vs. FIFO) and its 46 timeouts.
  * `fair_wc` lets A borrow idle slots. It recovers most of the throughput (0.851 vs 0.889 jobs/s), halves A's timeouts, and keeps the light users' waits essentially unchanged.
  * The price of borrowing: a borrowed slot can hold a long step (up to 5 s) that a light user's newly arrived step must then wait for, because we never preempt.
  * We keep the hard cap as the default because the assignment requires a per-user concurrency limit. `fair_wc` is the better choice when utilization matters more than strict isolation.
* **No starvation.**
  * The oldest-job age is bounded in every policy (≤79 s), and A kept getting ≈half of the capacity throughout the burst.
  * Within a user, priority aging adds +1 per 10 s; across users, virtual time cannot run ahead indefinitely. Together these guarantee every runnable job is eventually selected.
  * Under *sustained* overload the deadline (60 s for short jobs) converts excessive waiting into explicit `TIMED_OUT`, rather than letting work queue forever.
* **Step-boundary scheduling limits short-job latency.**
  * Steps are not preempted, so a newly runnable short step can wait up to the remaining duration of the longest running step (5 s here). This repeats at each of its 7 steps whenever all slots are busy.
  * This is why light users' short jobs still show p95 waits of 8–16 s under the fair policies, although their medians are ~0.2 s.
  * Shorter steps, a reserved slot for short work, or preemptive cancellation of long steps (with their retry cost) would reduce this tail.
* **Variance.** Seeds produce different arrival streams: 191–224 jobs per run, and seed 103 had the largest A burst. That causes most of the per-run spread in throughput and timeouts (see `tables.md`). The policy ranking is the same for every seed.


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
* **Measured effect:** light users' p95 wait dropped from ≈45 s (FIFO) to 7–16 s, with 0 rejections and 0 timeouts for them. The heavy user still received ≈half the capacity during contention, so it was not starved.
* **Under sustained overload:**
  * Admission control rejects new jobs with `429` and `Retry-After`, first for the user whose own queue is full (`rejected_tenant_queue`), so other users stay admitted.
  * Admitted jobs that cannot be served before their deadline end in `TIMED_OUT`, so queues stay bounded and the outcome is explicit.
  * Both costs land on the overloading user (A: 30–34 % rejected, 20–46 timed out; B/C/D: none).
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

## 6. Limitations and threats to validity

* **Single PostgreSQL primary.** It is a single point of failure, and its throughput bounds the harness. Scheduling decisions are serialized by an advisory lock: fine for LLM-bound steps (claims take ~1 ms), not for millions of tiny tasks. HA would need streaming replication and failover; the guarantees hold as long as committed transactions survive.
* **Timers need a live process.** Deadlines and lease expiry are enforced by worker sweepers. If *all* workers are down, a deadline is applied right after the first worker starts (0.37 s measured). The decision is still correct, because receipt times are durable.
* **Clock.** All timing decisions use the DB clock. Measured latencies mix DB time and client wall time on the same host only.
* **Lease TTL trade-off.** 5 s means up to ~5 s of extra latency when a *different* worker must take over. A shorter TTL detects loss faster but risks false expiry during long GC/network pauses. Fencing makes false expiry safe (the stale result is discarded), only wasteful.
* **Simulated load.** The Part 3 numbers come from the simulator on one laptop. Absolute throughput says nothing about a real model's latency distribution. The *relative* behaviour of the policies is the result.
* **Step-boundary scheduling.** A running long step is never preempted (see Part 3).
* **Uncertain LLM calls** cost tokens that are never reported by the server. They are estimated from the successful retry, so the numbers above are estimates.
* **Development constraint.** PyPI was unreachable from the development machine; the virtualenv was assembled from a local cache with the exact versions pinned in `requirements.txt`.
