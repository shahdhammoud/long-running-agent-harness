# Durable agent harness: long-running LLM jobs on an event-driven runtime

A harness that runs a multi-step report-writing agent. It persists progress, survives worker
crashes, waits for external approval without holding an execution slot, enforces deadlines and
cancellation, and schedules many users' work fairly under overload.

* **Report:** [`report/REPORT.pdf`](report/REPORT.pdf). The six questions of the assignment are answered in §8, one heading each.
* **Raw measurements:** `results/`. Generated tables: [`report/tables.md`](report/tables.md). Charts: `report/fig/`.

## Quick start

I kept the setup small: Docker (for one PostgreSQL container) and Python 3.12. No API key or VPN is
needed, because the tests and the three main experiments use a seeded simulator of the model and tools.

```bash
bash scripts/verify.sh
```

This starts the database, installs the dependencies, runs the 28 tests and recomputes the report's main
results from the raw data. It takes about 4 minutes and ends with `All checks passed.`

### By graded area

| Area | Points | Command | What it shows | Report |
|---|---:|---|---|---|
| Recovery and idempotency | 30 | `bash scripts/verify.sh recovery` | Killed jobs resume by themselves; a lost acknowledgement never publishes twice | §4 |
| Event-driven lifecycle | 25 | `bash scripts/verify.sh lifecycle` | Approvals, deadlines, cancellation, duplicates, and the race rule | §5 |
| Backpressure and scheduling | 25 | `bash scripts/verify.sh scheduling` | Limits hold; light users wait less under the fair policy than under FIFO | §6 |
| Reproducibility and analysis | 20 | `bash scripts/verify.sh reproducibility` | Same inputs for each policy, one code version, real-model runs | §2, §7–9 |

Each command prints one PASS or FAIL line per criterion, with the measured value. To repeat an area's
experiment now instead of only checking the saved results, add `--live`:

```bash
bash scripts/verify.sh recovery --live      # about 2 min (lifecycle: 6 min, scheduling: 12 min)
```

Live results go to `runs/live/`, so the saved measurements are not touched. §7 has the full-size
commands. The appendix of the report maps every requirement to its code and evidence.

### The five deliverables

| Deliverable | Where |
|---|---|
| Source code, pinned dependencies, infrastructure | `harness/`, `requirements.txt`, `requirements-lock.txt`, `docker-compose.yml` |
| README: stack choice, architecture, state model, setup | §1, §2, §4, §7 below (event format and rules: §5) |
| Scripts to reproduce failures, duplicate events and load | `verify.sh recovery --live`, `verify.sh lifecycle --live`, `verify.sh scheduling --live`, or the scripts in §7 |
| Automated checks | `tests/test_guarantees.py` (28 tests) |
| Report with environment, raw measurements, charts, explanations | `report/REPORT.pdf`, `results/` |

The tests use ports 18080, 18081 and 18090, the experiments 8080 and 8090, and PostgreSQL 55432.

Only `experiments/real_llm_run.py` calls a real model. I ran it on the course Qwen server (university
VPN); the measurements are in `results/real_llm_run.json`. It works with any OpenAI-compatible endpoint
set in `.env`.

---

## 1. Stack choice: "your choice", a custom event-driven runtime on PostgreSQL

### 1.1 Decision and justification

The harness is a **custom runtime whose only infrastructure is PostgreSQL 16**:

* the job table is the work queue;
* row locks are the serialization mechanism;
* leases with heartbeats provide failure detection;
* `LISTEN/NOTIFY` provides low-latency wake-ups.

Why not the two suggested options:

| Criterion | FastStream + RabbitMQ + PostgreSQL | Temporal | **Chosen: PostgreSQL-only runtime** |
|---|---|---|---|
| Consistency between a state update and "publishing the next event" | Two systems, so a dual write. Needs a transactional outbox, a relay process, and consumer dedup because the relay can re-publish. | Solved by the engine (history + task queues). | **Solved by construction.** The state update *is* the next work item (the job row becomes `QUEUED`), committed in one transaction. No outbox, no relay. |
| Redelivery of unfinished work | Broker redelivers unacked messages (ack timeouts, `x-delivery-limit`). Must be tuned against long LLM calls; a long call either blocks redelivery or triggers a duplicate. | Activity retries, heartbeat and start-to-close timeouts. | **Leases:** a claim gives `lease_expires_at` (TTL 5 s) renewed by a 1 s heartbeat. Expiry re-queues the job; the TTL is independent of how long a call takes. |
| Late results from a "dead" worker | Must be filtered by hand (idempotent consumers). | Engine discards them. | **Fencing token:** a result commits only if `lease_token` still matches (`WHERE lease_token=$1 AND status='RUNNING'`). |
| Timers (backoff, deadlines, approval wait) | Need delayed-message plugins or an external scheduler, plus state reconciliation. | Durable timers. | Plain columns (`ready_at`, `deadline_at`) evaluated against DB time. They survive restarts by construction. |
| Per-user concurrency limits, weighted fairness, admission control | Hard: needs a per-tenant queue topology and a custom dispatcher with a global view. | Not built in (task-queue rate limits only); a custom scheduler is still needed. | One SQL query with a global view, serialized by an advisory lock: `ORDER BY vtime`, cap check, queue-length check. |
| Event dedup, correlation, race rule | Hand-written in both alternatives. | Signals are not deduplicated by business id; races handled in workflow code. | Primary key on `event_id`; the race rule is enforced under the job row lock (one place to reason about). |
| Determinism constraints | none | Workflow code must be deterministic; LLM calls must be Activities. | none |
| Moving parts to run and reproduce | Broker + DB + app | Temporal server + its DB + workers | **One DB container + Python processes** |
| What it costs us | | | We implement leases, sweeper, scheduler and retries ourselves, so they must be proven: 28 automated tests plus failure-injection experiments (which found and fixed three real bugs, each now covered by a regression test). One Postgres primary is the throughput ceiling and the single point of failure (Report §3). |

The deciding argument: the assignment grades *how* durability, deduplication, races and fairness
are achieved. With a single transactional store every guarantee is an explicit SQL predicate under
a lock, so each one can be pointed to, tested and measured. Throughput is not a constraint for this
workload: a claim takes about 1 ms, while steps take 0.1–10 s (real LLM: ~1–6 s).

### 1.2 How the four required properties are provided

| Property | Mechanism | Where |
|---|---|---|
| **Durable state** | Every job's status, next step, attempt, agent memory (`context`), lease, approval correlation and deadline live in `jobs`. Step outputs live in `step_results(job_id, step_seq)`. Events, transitions and external calls each have their own table. `fsync=on`, `synchronous_commit=on`. Workers keep nothing durable in memory. | `harness/schema.sql` |
| **Redelivery** | A runnable job is the row predicate `status='QUEUED' AND ready_at<=now()`. It stays runnable until a step commit or a terminal transition changes it, so work cannot be lost. A crashed or stalled holder loses the lease. The sweeper (every 0.25 s, in every worker) re-queues expired leases and counts the lost attempt. | `engine.claim`, `engine.expire_leases` |
| **Recovery** | Workers are stateless and resume from the DB: the job resumes at `next_step` with the persisted `context`. A restarted worker with the same `WORKER_ID` reclaims its previous incarnation's leases at startup (no TTL wait); any other worker takes over after the TTL. Calls in flight at the crash are marked `uncertain`. No manual state change is ever needed. | `engine.reclaim_own`, `engine.requeue_lost` |
| **Workload control** | Global limit `MAX_ACTIVE_STEPS` and per-tenant limit `MAX_ACTIVE_PER_TENANT`, both counted inside the serialized claim transaction. Admission limits `MAX_QUEUED` / `MAX_QUEUED_PER_TENANT` / `MAX_WAITING` give an observable `429` + `Retry-After` and are logged in `admissions`. A weighted-fair policy with priority aging. Waiting jobs hold no slot. | `engine.claim`, `engine.create_job` |

### 1.3 Message delivery settings

| Channel | Semantics | Settings |
|---|---|---|
| **Work items** (job rows) | At-least-once *execution* of a step; exactly-once *commit* of its result (fencing + PK). | Claim: `FOR UPDATE SKIP LOCKED` under `pg_advisory_xact_lock`. Lease TTL `LEASE_TTL_S=5`, heartbeat `HEARTBEAT_S=1`, sweeper `SWEEP_INTERVAL_S=0.25`. |
| **Wake-ups** (`NOTIFY jobs/events/revoked`) | Hints only: transactional (sent on commit), at-most-once, may be lost. | Fallback polling every `POLL_INTERVAL_S=0.2`. Correctness never depends on a notification. |
| **"Ack" of a step** | The commit of the step transaction. Before it, the step is retried; after it, never re-run. | Retry policy per step (section 3): timeout, max attempts, exponential backoff 0.5 s·2^(n-1) capped at 8 s, ±20 % jitter. A lost worker counts as an attempt (bounds crash loops). |
| **External events** (HTTP → `events` inbox) | Durable on `202`; deduplicated by `event_id` (redelivery → `200 duplicate`); applied exactly once, in receipt order per job, before any new step of the job. | Event loop wakes on `NOTIFY events` and polls every 0.2 s. Every receipt is logged (`event_receipts`). |
| **Outbound side effect** (publication service) | At-least-once requests, exactly-once *logical* effect via `Idempotency-Key: publish:<job_id>`. | Client timeout 3 s, 6 attempts, same backoff; a lost ack is retried and the service replays the existing publication. |

### Pinned dependencies
`requirements.txt` (exact pins of the direct dependencies, Python 3.12), `pyproject.toml` (same pins) and
`requirements-lock.txt` (the full transitive closure with exact versions; `pip install -r requirements-lock.txt` for a
bit-for-bit environment). Postgres: image
`postgres:16-alpine`.

## 2. Components

```
            HTTP (FastAPI)                         PostgreSQL 16                        worker processes (N)
 client ──► harness.api ──── INSERT job / event ──► jobs, events, tenants ◄── claim (lease) ─ executor slots × WORKER_SLOTS
 (CLI)       create/status/   (one tx, NOTIFY)      step_runs, step_results   heartbeat ──── heartbeat task per step
             events/cancel                          transitions, calls        sweeper ────── lease expiry, deadlines
                                                    reports, admissions       event loop ─── applies inbox events
                                                    pub.* (test service)            │
                                                                                    ├─► LLM: real (OpenAI-compatible Qwen) / simulator
                                                                                    ├─► tool: document store
 harness.pubsvc  ◄──────────── POST /publications (Idempotency-Key) ───────────────┘
 (external test service with its own schema; supports fault injection)
```

| Module | Role |
|---|---|
| `harness/schema.sql` | Tables, the transition-guard trigger, and the test service's schema |
| `harness/engine.py` | State machine: admission, claim/scheduling, commit/fail step, lease expiry, deadlines, event application. Each function is one transaction under the job row lock. |
| `harness/worker.py` | Worker process: executor slots, heartbeats, sweeper, event loop, revoke listener, crash-fault hooks |
| `harness/steps.py` | The agent (step functions and its decision points) |
| `harness/llm.py`, `harness/tools.py` | Real LLM client, simulator, error classification; document tool; publication client |
| `harness/pubsvc.py` | Test publication service with idempotency keys and `drop_ack` / `error_503` faults |
| `harness/api.py`, `scripts/cli.py` | HTTP API and CLI |
| `experiments/*.py` | Reproducible experiments (Part 1/2/3, real LLM) and the analysis script |
| `tests/test_guarantees.py` | Automated checks of the key guarantees (28 tests) |
| `scripts/verify.sh`, `experiments/check_results.py` | Setup, tests and result checks, by graded area |
| `scripts/trace_job.py`, `scripts/cli_demo.sh` | Correlated per-job log timeline; CLI end-to-end demo |

## 3. The agent and its steps

```
fetch_docs ─► agent_decide ◄──► read_doc            (LLM chooses: read_doc(doc_id) | write_draft)
                   │
                   ▼
                 draft ─► review_decide ─► [WAITING_EVENT: approval] ─► publish ─► SUCCEEDED
                   ▲      (LLM or policy:              │ rejected (≤ MAX_REVISIONS)
                   │       request_approval|complete)  │
                   └───────────────────────────────────┘
```

* **Decision points:**
  * `agent_decide` chooses between a tool call and drafting.
  * `review_decide` chooses between requesting approval and completing. In `approval=auto` mode the LLM decides; `required` and `none` are fixed policies.
* **Bounds** (all enforced in code; defaults can be changed through env):

  | resource | bound |
  |---|---|
  | agent decisions | `MAX_AGENT_STEPS` = 8 per job; after that `write_draft` is forced |
  | documents read | `max_docs` (default 5) |
  | drafts | 1 + `MAX_REVISIONS` (1) = 2 |
  | tokens | `MAX_JOB_TOKENS` = 60 000 per job. At 70 % the agent is forced to draft; at 100 % any further LLM call fails the job permanently (`token budget exhausted`). |
  | attempts | per-step `max_attempts` (3–6); a lost worker counts as an attempt |
  | time | per-step timeout, capped by the remaining deadline; the job deadline covers queue, run and approval time |
  | steps per job | at most 1 + 8 decisions + 5 reads + 2 × (draft + review) + publish = **19** |
  | LLM calls per job | at most 19 × 3 attempts (≈57); in practice 12 |

* **What is persisted after each step** (one transaction: the `step_results` row + the `jobs.context` update):

  | step | persisted result | context after the step |
  |---|---|---|
  | `fetch_docs` | document list (ids, titles) | `docs`, empty `notes` |
  | `agent_decide` | the decision `{action, doc_id}` (or `forced` reason) | `decisions[]`, `pending_doc` |
  | `read_doc` | `doc_id`, extracted facts | `notes[doc_id]` |
  | `draft` | draft version, length | `draft`, `draft_version` |
  | `review_decide` | decision `request_approval` / `complete` | `review_decision`; `approval_id` issued on the job row |
  | (approval event) | – (the event row is the record) | `approval` or `feedback` + `revisions` |
  | `publish` | `publication_id`, `replayed`, report sha256 | `publication`; the report itself is in `reports` |

  A step whose result is committed is never executed again (fenced commit + primary key on
  `(job_id, step_seq)`).

### Retry policy (defaults; env-overridable as `STEP_<NAME>_TIMEOUT_S`, `_MAX_ATTEMPTS`, …)

| step | timeout | max attempts | backoff |
|---|---|---|---|
| fetch_docs | 10 s | 4 | 0.5 s·2^(n-1), cap 8 s, ±20 % jitter |
| agent_decide / read_doc / review_decide | 60 s | 3 | same |
| draft | 120 s | 3 | same |
| publish | 3 s (client) | 6 | same |

* **Transient errors (retried):** timeouts, connection errors, HTTP 408/425/429/5xx, a lost worker
  (lease expiry), and unexpected exceptions.
* **Permanent errors (fail immediately):** other HTTP 4xx, unknown collection or document, and
  idempotency-key conflicts (409).
* When attempts are exhausted the job becomes `FAILED`, with a `terminal_reason` such as
  `step draft exhausted 3/3 attempts; last error: …`.

## 4. State model

States: `QUEUED`, `RUNNING`, `WAITING_EVENT`, and the terminal states `SUCCEEDED`, `FAILED`,
`CANCELLED`, `TIMED_OUT`.

`QUEUED` means *runnable and waiting for an execution slot*. Every step boundary passes through
`QUEUED`, which is what makes scheduling happen at step boundaries.

| from | to | trigger |
|---|---|---|
| (new) | QUEUED | admission |
| QUEUED | RUNNING | claim (lease granted, `attempt += 1`) |
| RUNNING | QUEUED | step committed (next step), transient failure (with backoff), or lease expired |
| RUNNING | WAITING_EVENT | `review_decide` requested approval (`approval_id` issued) |
| RUNNING | SUCCEEDED | publish committed |
| RUNNING | FAILED | permanent error or attempts exhausted |
| WAITING_EVENT | QUEUED | approval granted (→ publish) or rejected with revisions left (→ draft) |
| WAITING_EVENT | FAILED | rejected, no revisions left |
| QUEUED / RUNNING / WAITING_EVENT | CANCELLED | `job.cancel` event (not after the commit point) |
| QUEUED / RUNNING / WAITING_EVENT | TIMED_OUT | `deadline_at` passed (not after the commit point) |
| QUEUED | FAILED | reserved: permitted by the trigger as a safety valve, not produced by the current code |

Terminal states are **absorbing**. Every transition either has a `WHERE status = …` / `lease_token` guard in the UPDATE, or runs after `SELECT … FOR UPDATE` plus a status check in code within the same transaction. On top of that, a
PostgreSQL trigger (`jobs_guard`) rejects any transition outside this table, as well as *any*
modification of a terminal row.

`WAITING_EVENT` holds no lease and no executor slot. The job is just a row.

### Job fields and defaults

| Field | Default |
|---|---|
| `job_id` | UUID |
| `tenant_id` | required |
| `created_at` | DB time |
| `deadline_at` | `created_at + deadline_s` (default 600 s); covers queue time, running and approval waiting |
| `priority` | 0–9, default 5; aging adds +1 per 10 s of job age within a tenant |
| `idempotency_key` | optional; unique per tenant |

## 5. External events

**Format** (`POST /jobs/{job_id}/events`):

```json
{"event_id": "approve-7f3c…", "type": "approval.granted", "payload": {"approval_id": "…", "by": "alice"}}
```

| type | payload | effect |
|---|---|---|
| `approval.granted` | `approval_id` | WAITING_EVENT → QUEUED (publish) |
| `approval.rejected` | `approval_id`, `comment` | → QUEUED (re-draft with the feedback) or FAILED when no revisions are left |
| `job.cancel` | `reason` (optional) | → CANCELLED |

`/approve`, `/reject` and `/cancel` are wrappers that build these events. Their default `event_id`
is `approve:<approval_id>`, so retrying the same approval is naturally deduplicated. `/cancel`
generates a random `event_id` unless the client passes one; a client that retries a cancel should
pass its own `event_id` (an un-deduplicated second cancel is harmless: it is recorded as `ignored_terminal`).

**Processing rules**

1. **Receipt:**
   * `event_id` is the deduplication key (primary key of `events`).
   * The insert takes the job row lock, and `received_at` is DB time taken after that lock.
   * The API answers `202` for a new event, `200 {"duplicate": true}` for a redelivery, `404` for an unknown job, and `409` if the `event_id` was already used for a *different* job (never silently merged).
   * Every delivery attempt is logged in `event_receipts`.
2. **Application:**
   * Worker event loops apply pending events per job, in `received_at` order, under the job row lock (a `LISTEN events` wake-up plus a 200 ms poll).
   * A job with unprocessed events is **not claimable**, so events always take effect before a new step starts. This is re-checked with a fresh snapshot *after* the row lock is taken: under READ COMMITTED, an event committed between the claim query's snapshot and the lock would otherwise be missed. A race test found exactly this bug (1 of 30 trials) before the fix.
3. **Outcomes** (`events.outcome`):

   | outcome | meaning |
   |---|---|
   | `applied` | the event changed the job's state |
   | `ignored_terminal` | the job is already terminal |
   | `stale_approval` | the `approval_id` doesn't match the current request |
   | `invalid_state` | e.g. an approval while the job is RUNNING |
   | `late_after_deadline` | received after `deadline_at`: the event itself is not applied, but its processing detects the passed deadline and moves the job to TIMED_OUT (same result the sweeper would produce; unit-tested in `test_event_decision_rules`) |
   | `too_late_commit_point` | cancel after publish started |
   | `bad_type` | unknown event type |

   Apart from the `late_after_deadline` case above (which applies the *deadline*, not the event), an event that is not applied never changes state.

### Races: one documented rule

1. All transitions of a job are linearized by its row lock, and terminal states never change.
2. **Effective times:**
   * An external event takes effect at its durable receipt (`received_at`).
   * The deadline takes effect at `deadline_at`.
   * A step completion takes effect at its commit.

   Consequences:
   * A cancel received before a step's result is committed wins: the result is discarded and no new step starts.
   * A step result committed after the deadline is discarded (`TIMED_OUT`).
   * An approval received before the deadline is honoured even if it is processed later (e.g. the worker was down). The job then goes straight to the commit point, because no cancel/deadline window is left.
   * **Approval vs cancel: the cancel wins unless the publish step has already been claimed.** If the cancel is received first, the approval is `ignored_terminal`. If the approval is received first, the job is queued for `publish`; a cancel received before publish is claimed still cancels it, because a job with a pending event is not claimable. A cancel received after the claim is `too_late_commit_point`. (Measured in Report §5: 18 / 11 / 1 trials for the three orders, 0 violations.)
3. **Commit point:** once the publish step has been claimed, cancel and deadline no longer apply.
   The publication is idempotent and finishes (`SUCCEEDED`) or exhausts its retries (`FAILED`).
   A later cancel is recorded as `too_late_commit_point`. **No compensation is ever needed:** no
   side effect is performed before the commit point, because saving the report row and the
   publication both happen inside `publish`.

   *Edge cases of the commit point:*
   * **Deadline overrun.** Past the commit point the deadline no longer applies, so a job can finish after `deadline_at`. The overrun is bounded: at most 6 attempts × 3 s timeout + backoff 0.5+1+2+4+8 s (+20 % jitter) + a final 2 s lookup ≈ **39 s**.
   * **Every acknowledgement is lost.** After the last attempt the worker looks the publication up (`GET /publications?job_id=…`). If it exists, the job is `SUCCEEDED` with `reconciled: true`; if not, it is `FAILED` with `publication lookup: not found`. If the service cannot be reached, the reason says `outcome uncertain`. The lookup is not made when the worker itself dies during the last attempt.

### Cancellation boundaries

* **QUEUED / WAITING_EVENT:** immediate. No slot is held.
* **RUNNING:**
  * The state becomes `CANCELLED` at once and the lease is revoked.
  * A `NOTIFY revoked` makes the owning worker cancel the in-flight asyncio task. A heartbeat that fails (≤ `HEARTBEAT_S`) is the fallback.
  * The external HTTP call is abandoned. A late result fails the lease-token check and is discarded (`step_runs.status='discarded'`), and no further steps are launched.
  * An LLM call the server already processed may still have consumed tokens. These are recorded as `calls.outcome='aborted'`.

## 6. Guarantees, and where they come from

| Guarantee | Infrastructure (PostgreSQL) | Application code |
|---|---|---|
| Job state and step results survive crashes | ACID commit, fsync | Committing everything about a step in one transaction |
| No lost work after a worker crash | – | Leases + heartbeats + sweeper; reclaim on restart |
| A persisted step is never re-run | PK `step_results(job_id, step_seq)` | Fencing: commit only if `lease_token` still matches |
| One logical job per idempotency key | `UNIQUE(tenant_id, idempotency_key)` | Request-hash comparison (`409` on mismatch); serialized admission |
| One logical publication per job | `UNIQUE(idempotency_key)` in the service | Stable key `publish:<job_id>` reused by every retry |
| Event processed at most once (state effect exactly once) | PK `events(event_id)`, row locks | Per-job ordered application, outcome recording |
| Terminal states absorbing | Trigger `jobs_guard` | `WHERE status=…` guards everywhere |
| Concurrency and queue limits | Advisory locks (serialized claim/admission) | Counting queries in the claim/admission transactions |

**Exactly-once claims are limited to:**

* the *state effect* of a step result or an event on the job record (inside PostgreSQL);
* the *logical publication* in the test publication service (via its idempotency key).

LLM and tool calls are **at-least-once**. A call whose worker died has an unknown outcome
(`calls.outcome='uncertain'`) and is repeated. See Report §4 for how often this happens and what
it costs.

## 7. Setup and running

```bash
docker compose up -d                                   # PostgreSQL on 127.0.0.1:55432
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env                                   # LLM_BASE_URL / LLM_API_KEY / LLM_MODEL (real runs only)
# Any OpenAI-compatible endpoint works for the real-LLM run (the course server needs its VPN). For providers that reject
# the vLLM/Qwen-specific `chat_template_kwargs`, set LLM_DISABLE_THINKING=0. Everything else uses the simulator.
export PYTHONPATH=.

# run the stack by hand (pubsvc :8090, api :8080, one worker; logs in runs/logs/)
.venv/bin/python -m harness.devstack up                # stop with Ctrl-C
# or separately
.venv/bin/python -m uvicorn harness.pubsvc:app --port 8090
.venv/bin/python -m uvicorn harness.api:app --port 8080
WORKER_ID=w1 .venv/bin/python -m harness.worker

# CLI
.venv/bin/python scripts/cli.py create --tenant alice --approval required     # simulator; add --llm real for the real model
.venv/bin/python scripts/cli.py status <job_id>
.venv/bin/python scripts/cli.py approve <job_id>        # uses the current approval_id
.venv/bin/python scripts/cli.py cancel <job_id>
.venv/bin/python scripts/cli.py event <job_id> <event_id> approval.granted '{"approval_id": "..."}'
```

### Reproducing every experiment

```bash
.venv/bin/python -m pytest -q tests                    # automated guarantee checks (separate DB harness_test)
.venv/bin/python experiments/real_llm_run.py           # real LLM: clean run + SIGKILL during a real LLM call
.venv/bin/python experiments/part1_recovery.py 5       # crash/ack-loss/transient scenarios, 5 reps each
.venv/bin/python experiments/part2_lifecycle.py 30     # approvals, deadlines, duplicates, races, restarts
.venv/bin/python experiments/part3_load.py all         # FIFO, fair, fair_wc with 6 seeds each (~65 min)
.venv/bin/python experiments/part3_weights_aging.py   # weights 3:2:1 vs share; priority aging on/off (~4 min)
bash scripts/cli_demo.sh                               # CLI end to end (needs a running stack)
.venv/bin/python scripts/trace_job.py <job_id>         # correlated timeline from all components' logs
.venv/bin/python experiments/check_results.py          # checks every criterion against results/
.venv/bin/python experiments/analyze.py                # -> report/tables.md, report/fig/*.png
```

### Configuration (env)

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgresql://harness:harness@127.0.0.1:55432/harness` | |
| `LEASE_TTL_S` / `HEARTBEAT_S` | 5 / 1 | failure detection |
| `SWEEP_INTERVAL_S` / `POLL_INTERVAL_S` | 0.25 / 0.2 | timers / fallback polling |
| `MAX_ACTIVE_STEPS` | 4 | global concurrently executing steps |
| `MAX_ACTIVE_PER_TENANT` | 2 | per-tenant concurrently executing steps (fair policy) |
| `MAX_QUEUED` / `MAX_QUEUED_PER_TENANT` | 200 / 100 | admission bounds (QUEUED+RUNNING jobs); `429` + `Retry-After` when exceeded |
| `MAX_WAITING` | 500 | jobs waiting for approval; `429` (`rejected_waiting_limit`) when reached |
| `SCHED_POLICY` | `fair` | `fair` (weighted fair queuing across tenants, hard per-tenant cap), `fair_wc` (same, but the cap is work-conserving: idle slots may be borrowed) or `fifo` (shared FIFO baseline) |
| `AGING_S_PER_PRIORITY` | 10 | priority aging inside a tenant |
| `WORKER_SLOTS` | 4 | executor tasks per worker process |
| `DEFAULT_DEADLINE_S` / `DEFAULT_PRIORITY` | 600 / 5 | |
| `MAX_AGENT_STEPS` / `MAX_JOB_TOKENS` / `MAX_REVISIONS` | 8 / 60000 / 1 | agent bounds |
| `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_DISABLE_THINKING` | from `.env` | real model (never committed) |
| `PUBLISH_IDEMPOTENCY` | 1 | `0` only for the counterfactual experiment |
| `FAULT_CRASH` | – | test hook: `after_commit:<step>`, `before_commit:<step>`, `during:<step>:<sec>` |

### Logs
Every component writes JSON lines with correlation fields: `job_id`, `tenant_id`, `step`,
`step_seq`, `attempt`, `event_id`, `worker_id`, `lease`. The same identifiers key the `transitions`,
`step_runs`, `calls` and `events` tables (`GET /jobs/{id}/history`).
