#!/usr/bin/env bash
# Crash test: SIGKILL a worker while it holds leased jobs, and confirm that the lease
# reaper recovers them with nothing lost and nothing completed twice.
#
#   ./scripts/chaos.sh            (uses a 10s lease and 2s reaper interval)
#
# Load: 500 jobs/s of sleep(200ms) for 40s, so each worker always has jobs in flight.
set -euo pipefail
cd "$(dirname "$0")/.."
psql() { docker compose exec -T postgres psql -U jobs -d jobs -X -q "$@"; }

echo "==> restarting 3 workers with WORKER_LEASE=10s REAPER_INTERVAL=2s"
WORKER_LEASE=10s REAPER_INTERVAL=2s docker compose up -d --force-recreate --scale worker=3 worker >/dev/null 2>&1
sleep 8
psql -c "TRUNCATE dead_letter_jobs, job_effects, jobs"

echo "==> starting load in the background"
docker compose --profile loadtest run --rm -d --name k6-chaos \
  -e RATE=500 -e DURATION=40s -e JOB_TYPE=sleep -e SLEEP_MS=200 \
  k6 run --quiet /scripts/steady.js >/dev/null

sleep 15
VICTIM=$(docker compose ps -q worker | head -1)
VICTIM_NAME=$(docker inspect -f '{{.Name}}' "$VICTIM" | tr -d /)
HELD=$(psql -tA -c "SELECT count(*) FROM jobs WHERE status='running' AND locked_by = (
         SELECT locked_by FROM jobs WHERE status='running' GROUP BY locked_by ORDER BY count(*) DESC LIMIT 1)")
echo "==> kill -9 $VICTIM_NAME (busiest lease holder has $HELD jobs in flight)"
docker kill -s KILL "$VICTIM" >/dev/null

docker wait k6-chaos >/dev/null 2>&1 || true
echo "==> load finished; waiting for drain (orphaned leases expire after 10s)"
for i in $(seq 1 120); do
  pending=$(psql -tA -c "SELECT count(*) FROM jobs WHERE status IN ('queued','running')")
  [ "$pending" = "0" ] && break
  sleep 1
done

OUT="loadtest/results/chaos-$(date +%Y%m%d-%H%M%S).txt"
{
  echo "# chaos: killed $VICTIM_NAME mid-run"
  echo; echo "## jobs recovered from expired leases"
  psql -c "SELECT count(*) AS jobs_reaped_after_lease_expiry,
                  count(*) FILTER (WHERE status = 'succeeded') AS then_succeeded
             FROM jobs WHERE errors::text LIKE '%lease expired%'"
  echo; echo "## reaper log lines"
  docker compose logs worker 2>/dev/null | grep -E 'reaper:' | sed -E 's/^.*(reaper:)/\1/' | head -5
  echo; echo "## invariants"
  psql < loadtest/verify.sql
} | tee "$OUT"

echo "==> restoring workers to default settings"
docker compose up -d --force-recreate --scale worker=3 worker >/dev/null 2>&1
grep -qE '\| f$' "$OUT" && { echo "!! invariant failed" >&2; exit 1; } || true
