-- Worker presence, for the dashboard. Each worker upserts its row every second. A row whose
-- last_seen goes stale is a crashed worker; a graceful shutdown deletes its row.
CREATE TABLE workers (
    worker_id       text        PRIMARY KEY,
    started_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_seen       timestamptz NOT NULL DEFAULT clock_timestamp(),
    concurrency     int         NOT NULL,
    in_flight       int         NOT NULL DEFAULT 0,
    succeeded       bigint      NOT NULL DEFAULT 0,
    failed          bigint      NOT NULL DEFAULT 0,  -- failed attempts (retried or dead-lettered)
    reaped          bigint      NOT NULL DEFAULT 0,  -- expired leases this worker's reaper took back
    kill_requested  boolean     NOT NULL DEFAULT false -- demo mode only: worker halts on next heartbeat
);
