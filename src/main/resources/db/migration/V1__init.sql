-- Core queue table. One row per job; workers claim rows with FOR UPDATE SKIP LOCKED.
CREATE TABLE jobs (
    id               uuid        PRIMARY KEY,
    idempotency_key  text        UNIQUE,                 -- NULLs never conflict
    type             text        NOT NULL,
    payload          jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status           text        NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'succeeded', 'dead')),
    attempts         int         NOT NULL DEFAULT 0,
    max_attempts     int         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    run_at           timestamptz NOT NULL DEFAULT now(), -- not eligible before this (retry backoff)
    locked_by        text,                               -- worker id holding the lease
    locked_until     timestamptz,                        -- lease expiry; reaper requeues after this
    last_error       text,
    errors           jsonb       NOT NULL DEFAULT '[]'::jsonb, -- per-attempt error history
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at       timestamptz,                        -- first time any worker picked it up
    completed_at     timestamptz
) WITH (fillfactor = 80);

-- Claim path: only queued rows are indexed, so the index stays small as jobs finish.
CREATE INDEX jobs_queued_run_at_idx ON jobs (run_at) WHERE status = 'queued';
-- Reaper path: find expired leases.
CREATE INDEX jobs_running_lease_idx ON jobs (locked_until) WHERE status = 'running';

-- The table churns constantly; vacuum it far more aggressively than the default 20%.
ALTER TABLE jobs SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.02,
    autovacuum_vacuum_cost_delay = 0
);

-- Dead-letter queue. A row is written in the same transaction that marks the job 'dead'.
-- Replaying a job keeps its id, so one job can have several DLQ rows over time.
CREATE TABLE dead_letter_jobs (
    id               bigserial   PRIMARY KEY,
    job_id           uuid        NOT NULL REFERENCES jobs (id),
    type             text        NOT NULL,
    payload          jsonb       NOT NULL,
    idempotency_key  text,
    attempts         int         NOT NULL,
    errors           jsonb       NOT NULL,
    last_error       text,
    failed_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    replayed_at      timestamptz
);
CREATE INDEX dead_letter_pending_idx ON dead_letter_jobs (failed_at) WHERE replayed_at IS NULL;

-- Side-effect ledger for the demo handlers. Written in the same transaction as the fenced
-- completion, so a job's effect is committed at most once. `duplicates` counts any
-- second completion attempt that got past the fence; it must stay 0.
CREATE TABLE job_effects (
    job_id       uuid        PRIMARY KEY,
    worker_id    text        NOT NULL,
    attempt      int         NOT NULL,
    duplicates   int         NOT NULL DEFAULT 0,
    recorded_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);
