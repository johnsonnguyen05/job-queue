#!/usr/bin/env bash
# Run one k6 scenario against the running compose stack, wait for the queue to drain, then
# report worker-side throughput/latency and check the correctness invariants.
#
#   ./loadtest/run.sh steady        RATE=2000 DURATION=60s JOB_TYPE=noop|sleep SLEEP_MS=10
#   ./loadtest/run.sh ramp          PEAK=8000 STEP=20s
#   ./loadtest/run.sh mixed         RATE=1000 DURATION=60s
#   ./loadtest/run.sh idempotency   KEYS=2000
#
# Results go to loadtest/results/<name>-<timestamp>.{json,k6.txt,sql.txt}.
set -euo pipefail
cd "$(dirname "$0")/.."

SCENARIO=${1:?usage: run.sh steady|ramp|mixed|idempotency}
psql() { docker compose exec -T postgres psql -U jobs -d jobs -X -q "$@"; }

WORKERS=$(docker compose ps -q --status running worker | wc -l | tr -d ' ')
case "$SCENARIO" in
  steady)      SCRIPT=steady.js;         NAME="steady-${JOB_TYPE:-noop}-${RATE:-1000}rps-${WORKERS}w" ;;
  ramp)        SCRIPT=ramp.js;           NAME="ramp-${PEAK:-8000}peak-${WORKERS}w" ;;
  mixed)       SCRIPT=mixed_failures.js; NAME="mixed-${RATE:-1000}rps-${WORKERS}w" ;;
  idempotency) SCRIPT=idempotency.js;    NAME="idempotency-${KEYS:-2000}keys-${WORKERS}w" ;;
  *) echo "unknown scenario: $SCENARIO" >&2; exit 2 ;;
esac
OUT="loadtest/results/${NAME}-$(date +%Y%m%d-%H%M%S)"
mkdir -p loadtest/results

if [ "${WARMUP:-15s}" != "0" ]; then
  echo "==> warming up the JVMs (${WARMUP:-15s} at 1000 req/s, not measured)"
  docker compose --profile loadtest run --rm --quiet-pull -e RATE=1000 -e DURATION="${WARMUP:-15s}" \
    k6 run --quiet --no-summary --no-thresholds /scripts/steady.js >/dev/null 2>&1 || true
  for i in $(seq 1 60); do
    [ "$(psql -tA -c "SELECT count(*) FROM jobs WHERE status IN ('queued','running')")" = "0" ] && break
    sleep 1
  done
fi

echo "==> $NAME (workers=$WORKERS): resetting tables"
psql -c "TRUNCATE dead_letter_jobs, job_effects, jobs"

echo "==> running k6 ($SCRIPT)"
K6_EXIT=0
docker compose --profile loadtest run --rm --quiet-pull \
  -e RATE -e DURATION -e JOB_TYPE -e SLEEP_MS -e PEAK -e STEP -e KEYS \
  k6 run --quiet --summary-export "/scripts/results/$(basename "$OUT").json" "/scripts/$SCRIPT" \
  2>&1 | tee "$OUT.k6.txt" || K6_EXIT=$?

echo "==> waiting for the queue to drain"
for i in $(seq 1 600); do
  pending=$(psql -tA -c "SELECT count(*) FROM jobs WHERE status IN ('queued','running')")
  [ "$pending" = "0" ] && break
  [ $((i % 10)) -eq 0 ] && echo "    still pending: $pending"
  sleep 1
done

{
  echo "# $NAME  (workers=$WORKERS, $(date -u +%FT%TZ))"
  if [ "$SCENARIO" != "idempotency" ]; then
    echo; echo "## worker-side throughput and end-to-end latency"
    psql < loadtest/e2e_latency.sql
  fi
  echo; echo "## invariants"
  psql < loadtest/verify.sql
  if [ "$SCENARIO" = "mixed" ]; then
    echo; echo "## per-type outcomes"
    psql < loadtest/verify_mixed.sql
  fi
  if [ "$SCENARIO" = "idempotency" ]; then
    echo; echo "## distinct jobs created (must equal KEYS=${KEYS:-2000})"
    psql -c "SELECT count(*) AS jobs, count(DISTINCT idempotency_key) AS distinct_keys FROM jobs"
  fi
} | tee "$OUT.sql.txt"

if grep -qE '\| f$' "$OUT.sql.txt"; then
  echo "!! an invariant failed (see $OUT.sql.txt)" >&2
  exit 1
fi
echo "==> done: $OUT.* (k6 exit $K6_EXIT)"
exit "$K6_EXIT"
