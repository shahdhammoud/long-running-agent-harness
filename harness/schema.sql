-- Durable state for the agent harness. PostgreSQL is the single source of truth:
-- job state, persisted step results, the event inbox, timers (ready_at/deadline_at),
-- leases and the audit log all live here, and every state transition is one
-- ACID transaction under the job's row lock.

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id     text PRIMARY KEY,
    weight        double precision NOT NULL DEFAULT 1.0,   -- fair-share weight
    max_active    integer,                                 -- NULL -> MAX_ACTIVE_PER_TENANT
    max_queued    integer,                                 -- NULL -> MAX_QUEUED_PER_TENANT
    vtime         double precision NOT NULL DEFAULT 0,     -- WFQ virtual time (seconds of service / weight)
    ewma_step_s   double precision NOT NULL DEFAULT 1.0,   -- estimate used to pre-charge a dispatch
    created_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS jobs (
    job_id            uuid PRIMARY KEY,
    tenant_id         text NOT NULL REFERENCES tenants(tenant_id),
    idempotency_key   text,
    request_hash      text NOT NULL,
    status            text NOT NULL CHECK (status IN ('QUEUED','RUNNING','WAITING_EVENT',
                                                      'SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')),
    priority          integer NOT NULL DEFAULT 5 CHECK (priority BETWEEN 0 AND 9),
    job_class         text NOT NULL DEFAULT 'default',
    params            jsonb NOT NULL,
    context           jsonb NOT NULL DEFAULT '{}'::jsonb,   -- agent memory built from persisted step results
    next_step         text,                                 -- step to run when QUEUED
    step_seq          integer NOT NULL DEFAULT 0,           -- sequence number of next_step
    attempt           integer NOT NULL DEFAULT 0,           -- attempts started for next_step
    ready_at          timestamptz NOT NULL,                 -- durable retry timer (not eligible before)
    queued_at         timestamptz,                          -- when it last became runnable
    lease_owner       text,
    lease_token       uuid,
    lease_expires_at  timestamptz,
    approval_id       uuid,
    approval_requested_at timestamptz,
    commit_point      boolean NOT NULL DEFAULT false,       -- publish started: cancel/deadline no longer apply
    created_at        timestamptz NOT NULL,
    deadline_at       timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    first_started_at  timestamptz,
    finished_at       timestamptz,
    terminal_reason   text,
    agent_steps       integer NOT NULL DEFAULT 0,
    llm_calls         integer NOT NULL DEFAULT 0,
    tool_calls        integer NOT NULL DEFAULT 0,
    tokens_in         bigint NOT NULL DEFAULT 0,
    tokens_out        bigint NOT NULL DEFAULT 0,
    UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS jobs_runnable ON jobs (status, ready_at) WHERE status = 'QUEUED';
CREATE INDEX IF NOT EXISTS jobs_running ON jobs (status, lease_expires_at) WHERE status = 'RUNNING';
CREATE INDEX IF NOT EXISTS jobs_tenant_status ON jobs (tenant_id, status);

-- Terminal states are absorbing, and only documented transitions are allowed.
-- This is a last line of defence: application code already guards every UPDATE
-- with a WHERE status = ... predicate. Violations raise and are counted.
CREATE OR REPLACE FUNCTION jobs_guard_transition() RETURNS trigger AS $$
BEGIN
    IF NEW.status = OLD.status THEN
        IF OLD.status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT') AND NEW IS DISTINCT FROM OLD THEN
            -- terminal rows are frozen: no field may change after a terminal transition
            RAISE EXCEPTION 'terminal job % cannot be modified', OLD.job_id USING ERRCODE = 'P0001';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT') THEN
        RAISE EXCEPTION 'invalid transition % -> % for job % (terminal)', OLD.status, NEW.status, OLD.job_id
            USING ERRCODE = 'P0001';
    END IF;
    IF NOT ((OLD.status, NEW.status) IN (
        ('QUEUED','RUNNING'), ('QUEUED','CANCELLED'), ('QUEUED','TIMED_OUT'), ('QUEUED','FAILED'),
        ('RUNNING','QUEUED'), ('RUNNING','WAITING_EVENT'), ('RUNNING','SUCCEEDED'), ('RUNNING','FAILED'),
        ('RUNNING','CANCELLED'), ('RUNNING','TIMED_OUT'),
        ('WAITING_EVENT','QUEUED'), ('WAITING_EVENT','FAILED'), ('WAITING_EVENT','CANCELLED'),
        ('WAITING_EVENT','TIMED_OUT'))) THEN
        RAISE EXCEPTION 'invalid transition % -> % for job %', OLD.status, NEW.status, OLD.job_id
            USING ERRCODE = 'P0001';
    END IF;
    RETURN NEW;
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS jobs_guard ON jobs;
CREATE TRIGGER jobs_guard BEFORE UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION jobs_guard_transition();

-- One row per attempt to execute a step (claim -> finish). Never updated after finish.
CREATE TABLE IF NOT EXISTS step_runs (
    id            bigserial PRIMARY KEY,
    job_id        uuid NOT NULL REFERENCES jobs(job_id),
    tenant_id     text NOT NULL,
    job_class     text NOT NULL,
    step_seq      integer NOT NULL,
    step_name     text NOT NULL,
    attempt       integer NOT NULL,
    worker_id     text NOT NULL,
    lease_token   uuid NOT NULL,
    ready_at      timestamptz NOT NULL,      -- when the step became eligible (queue wait = started-ready)
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    status        text NOT NULL DEFAULT 'running',  -- running|succeeded|retry|failed|lost|aborted|discarded
    error         text
);
CREATE INDEX IF NOT EXISTS step_runs_job ON step_runs (job_id, step_seq, attempt);
CREATE INDEX IF NOT EXISTS step_runs_open ON step_runs (status) WHERE status = 'running';

-- Durably persisted step results. A (job, step_seq) present here is never executed again.
CREATE TABLE IF NOT EXISTS step_results (
    job_id        uuid NOT NULL REFERENCES jobs(job_id),
    step_seq      integer NOT NULL,
    step_name     text NOT NULL,
    result        jsonb NOT NULL,
    attempt       integer NOT NULL,
    completed_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, step_seq)
);

-- External event inbox. event_id is the deduplication key.
CREATE TABLE IF NOT EXISTS events (
    event_id      text PRIMARY KEY,
    job_id        uuid NOT NULL,
    type          text NOT NULL,
    payload       jsonb NOT NULL DEFAULT '{}'::jsonb,
    received_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    processed_at  timestamptz,
    outcome       text,       -- applied|ignored_terminal|stale_approval|invalid_state|too_late_commit_point|unknown_job|bad_type
    detail        text
);
CREATE INDEX IF NOT EXISTS events_pending ON events (received_at) WHERE processed_at IS NULL;
CREATE INDEX IF NOT EXISTS events_job ON events (job_id);

-- Every delivery attempt of an external event, including duplicates rejected by event_id.
CREATE TABLE IF NOT EXISTS event_receipts (
    id            bigserial PRIMARY KEY,
    event_id      text NOT NULL,
    job_id        uuid,
    type          text,
    duplicate     boolean NOT NULL,
    received_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Audit log of every state transition (also the "internal event" stream).
CREATE TABLE IF NOT EXISTS transitions (
    id            bigserial PRIMARY KEY,
    job_id        uuid NOT NULL,
    from_status   text,
    to_status     text NOT NULL,
    step_name     text,
    attempt       integer,
    event_id      text,
    worker_id     text,
    reason        text,
    at            timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS transitions_job ON transitions (job_id, id);

-- External calls (LLM / tool / publish). Inserted BEFORE the call and completed after,
-- so a crash leaves outcome = NULL: an *uncertain* call.
CREATE TABLE IF NOT EXISTS calls (
    id            bigserial PRIMARY KEY,
    job_id        uuid NOT NULL,
    step_seq      integer NOT NULL,
    step_name     text NOT NULL,
    attempt       integer NOT NULL,
    kind          text NOT NULL,          -- llm|tool|publish
    name          text NOT NULL,
    backend       text NOT NULL,          -- real|sim
    started_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at   timestamptz,
    outcome       text,                   -- ok|transient|permanent|aborted|NULL(uncertain)
    tokens_in     integer NOT NULL DEFAULT 0,
    tokens_out    integer NOT NULL DEFAULT 0,
    cost_usd      double precision NOT NULL DEFAULT 0,
    error         text
);
CREATE INDEX IF NOT EXISTS calls_job ON calls (job_id);

-- The final report artifact (idempotent upsert keyed by job).
CREATE TABLE IF NOT EXISTS reports (
    job_id        uuid PRIMARY KEY REFERENCES jobs(job_id),
    content       text NOT NULL,
    sha256        text NOT NULL,
    saved_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS admissions (
    id            bigserial PRIMARY KEY,
    tenant_id     text NOT NULL,
    idempotency_key text,
    job_id        uuid,
    job_class     text,
    outcome       text NOT NULL,   -- accepted|duplicate|conflict|rejected_global_queue|rejected_tenant_queue|rejected_waiting_limit
    at            timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS workers (
    worker_id     text PRIMARY KEY,
    pid           integer,
    started_at    timestamptz NOT NULL,
    ready_at      timestamptz,
    heartbeat_at  timestamptz
);

CREATE TABLE IF NOT EXISTS worker_incarnations (
    id            bigserial PRIMARY KEY,
    worker_id     text NOT NULL,
    pid           integer,
    started_at    timestamptz NOT NULL,
    ready_at      timestamptz NOT NULL,
    reclaimed     integer NOT NULL DEFAULT 0
);

-- ---------------------------------------------------------------------------
-- Test publication service ("external" system with its own schema).
CREATE SCHEMA IF NOT EXISTS pub;
CREATE TABLE IF NOT EXISTS pub.publications (
    publication_id  uuid PRIMARY KEY,
    idempotency_key text UNIQUE,          -- NULL when the client sends no key (counterfactual mode)
    job_id          uuid NOT NULL,
    report_sha256   text NOT NULL,
    title           text,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS pub.requests (
    id              bigserial PRIMARY KEY,
    idempotency_key text,
    job_id          uuid,
    result          text NOT NULL,        -- created|replayed|conflict|fault_503
    fault           text,
    at              timestamptz NOT NULL DEFAULT clock_timestamp()
);
