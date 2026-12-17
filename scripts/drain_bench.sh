#!/usr/bin/env bash
# Worker throughput, without the API in the way: preload a backlog of JOBS jobs straight
# into Postgres, start N workers, and time how fast they drain it.
#
#   ./scripts/drain_bench.sh <workers> [jobs=100000] [type=noop] [sleep_ms=10]
#
# Throughput = jobs / (last completed_at − first started_at), so JVM start-up is excluded.
set -euo pipefail
cd "$(dirname "$0")/.."

WORKERS=${1:?usage: drain_bench.sh <workers> [jobs] [type] [sleep_ms]}
JOBS=${2:-100000}
TYPE=${3:-noop}
SLEEP_MS=${4:-10}
psql() { docker compose exec -T postgres psql -U jobs -d jobs -X -q "$@"; }
OUT="loadtest/results/drain-${TYPE}-${JOBS}jobs-${WORKERS}w-$(date +%Y%m%d-%H%M%S).txt"

echo "==> stopping workers, preloading $JOBS '$TYPE' jobs"
docker compose up -d --no-recreate --scale worker=0 worker >/dev/null 2>&1
psql -c "TRUNCATE dead_letter_jobs, job_effects, jobs"
psql -c "INSERT INTO jobs (id, type, payload)
         SELECT gen_random_uuid(), '$TYPE', jsonb_build_object('ms', $SLEEP_MS) FROM generate_series(1, $JOBS)"
psql -c "VACUUM ANALYZE jobs"

echo "==> starting $WORKERS worker(s)"
docker compose up -d --no-recreate --scale worker="$WORKERS" worker >/dev/null 2>&1
for i in $(seq 1 900); do
  pending=$(psql -tA -c "SELECT count(*) FROM jobs WHERE status IN ('queued','running')")
  [ "$pending" = "0" ] && break
  [ $((i % 5)) -eq 0 ] && echo "    pending: $pending"
  sleep 1
done

{
  echo "# drain: $JOBS x $TYPE (sleep_ms=$SLEEP_MS), workers=$WORKERS, concurrency/worker=${WORKER_CONCURRENCY:-32}"
  psql -c "
    SELECT count(*) AS jobs_done,
           round(extract(epoch FROM max(completed_at) - min(started_at))::numeric, 2) AS span_s,
           round((count(*) / extract(epoch FROM max(completed_at) - min(started_at)))::numeric, 0) AS jobs_per_s,
           count(DISTINCT worker_id) AS workers_seen
      FROM jobs j JOIN job_effects e ON e.job_id = j.id
     WHERE j.status = 'succeeded'"
  psql < loadtest/verify.sql
} | tee "$OUT"
