# job-queue

A distributed job queue on **Postgres** (`SELECT … FOR UPDATE SKIP LOCKED`), built with **Java 25 / Spring Boot 4**. It has retries with jittered exponential backoff, idempotent enqueue, a dead-letter queue, lease-based crash recovery and fenced completions. It is load-tested with **k6** and deploys to **AWS** (ECS Fargate + RDS) with Terraform.

**Results:** 5,000 jobs/s end to end on a laptop with enqueue p99 27.7 ms and end-to-end p99 21.6 ms, and zero lost or duplicated jobs across every test, including `kill -9` of a worker mid-load. Full numbers and method: **[RESULTS.md](RESULTS.md)**.

![Live dashboard: jobs by state, throughput, workers with their job slots, and a crashed worker whose leased jobs are about to return to the queue](docs/dashboard.png)

## Live dashboard

`docker compose up -d --build`, then open **http://localhost:8080**. The page polls one endpoint (`GET /dashboard/state`) every second. On it you can:

- **Add one job and follow it** through each attempt. A flaky job fails twice, then succeeds; a poison job retries and lands in the dead-letter queue, where you can **replay** it.
- **Send a burst** of 100–5,000 jobs and watch throughput and worker slots fill.
- **Send the same request twice** with one `Idempotency-Key`: you get `201`, then `200` for the same job.
- **Crash a worker.** It halts on its next heartbeat without releasing anything, like `kill -9`. Its slots turn hatched with a countdown to lease expiry, the reaper returns its jobs to the queue, and Docker restarts it as a new worker.

The crash and "Delete all jobs" buttons only work with `DEMO_MODE=true`. Compose sets this for local use; it defaults to off everywhere else, including the Terraform deployment, and both actions are rate-limited.

### Recording a demo

A shorter lease makes the crash-recovery moment quicker on video:

```bash
export WORKER_LEASE=10s REAPER_INTERVAL=2s     # export, so every compose command sees it
docker compose up -d --build --scale worker=3
docker compose --profile loadtest run --rm -d -e RATE=120 -e DURATION=120s \
  -e JOB_TYPE=sleep -e SLEEP_MS=600 k6 run --quiet /scripts/steady.js   # steady background traffic
```

Then open the dashboard and record: add a flaky and a poison job, send 1,000 jobs, crash a worker, and wait for "The reaper returned N jobs… to the queue".

## Architecture

```
            ┌──────────── HTTP ────────────┐
 clients ──►│ API (Spring MVC, virtual     │  POST /jobs (Idempotency-Key)   GET /jobs/{id}
            │ threads, admission control)  │  GET /stats   GET /dlq   POST /dlq/{id}/replay
            └──────────────┬───────────────┘
              INSERT … ON CONFLICT DO NOTHING ; NOTIFY job_enqueued
                           ▼
                 ┌──────────────────────┐
                 │   Postgres           │  jobs · dead_letter_jobs · job_effects
                 └──────────────────────┘
              ▲  claim: UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED LIMIT n)
              │  complete / retry / dead-letter: fenced on (locked_by, attempts)
   ┌──────────┴─────────┬────────────────────┐
   │ worker 1           │ worker 2           │ worker N     each: claim loop + 32 virtual-thread slots,
   │ LISTEN + poll      │                    │              lease heartbeat, lease reaper
   └────────────────────┴────────────────────┘
```

The same jar runs as either role: `QUEUE_API_ENABLED` / `QUEUE_WORKER_ENABLED`.

### Job lifecycle

```
enqueue ─► queued ─claim─► running ─success─► succeeded
             ▲               │
             ├─ retryable failure, attempts left (run_at = now + jittered backoff)
             ├─ lease expired (worker died) ◄── reaper
             │               └─ attempts exhausted / NonRetryableException ─► dead ─► dead_letter_jobs
             └──────────────────────────── POST /dlq/{id}/replay ◄──────────────────┘
```

## Design decisions

| Concern | How it's handled | Where |
|---|---|---|
| **Concurrent claiming** | One atomic `UPDATE … WHERE id IN (SELECT … ORDER BY run_at FOR UPDATE SKIP LOCKED LIMIT n) RETURNING *`. Workers take disjoint rows without blocking each other. A partial index on `run_at WHERE status='queued'` keeps the scan small. | `JobRepository.claim` |
| **Back-pressure in the worker** | A semaphore of `WORKER_CONCURRENCY` slots. The loop claims only as many jobs as it has free slots, so claimed jobs never wait in memory while their lease runs down. | `WorkerLoop.loop` |
| **Low latency without hammering the DB** | Enqueue sends `NOTIFY`. Each worker LISTENs on a dedicated connection and falls back to adaptive polling (10 ms → 1 s backoff when idle). | `NotificationListener`, `WakeSignal` |
| **Retries** | Exponential backoff with full jitter: `random(0, min(cap, base·2^(attempt-1)))`. The job goes back to `queued` with a future `run_at`, so no worker holds it during the wait. Every attempt's error is appended to `errors` (jsonb). | `RetryPolicy`, `JobRepository.fail` |
| **Dead-letter queue** | When attempts are used up, or on a `NonRetryableException` (also used for unknown job types), one CTE statement marks the job `dead` **and** inserts the DLQ row, so the two can't diverge. Replay resets attempts and requeues the job, and can only happen once per DLQ entry. | `JobRepository.fail`, `replay` |
| **Crash recovery** | Each claim is a lease (`locked_until`), extended by a heartbeat every lease/3 while the job runs. Every worker runs a reaper that requeues expired leases, or dead-letters them on the final attempt. `SKIP LOCKED` makes concurrent reapers safe. | `WorkerLoop.heartbeat`, `reapExpiredLeases` |
| **Zombie workers** | Every transition out of `running` is **fenced** on `locked_by` + `attempts` (the attempt number acts as a fencing token). A worker that was paused past its lease and whose job was re-claimed elsewhere can't complete, retry or dead-letter it. | all `WHERE … AND locked_by = :w AND attempts = :a` |
| **Idempotent enqueue** | `UNIQUE (idempotency_key)` + `INSERT … ON CONFLICT DO NOTHING`. On conflict a *separate* `SELECT` (with a fresh snapshot) returns the winner, which is correct even when duplicates race. The response is `201` the first time, then `200` + `Idempotent-Replayed: true`, or `422` if the key is reused for a different job type. | `JobRepository.enqueue` |
| **Idempotent processing** | Delivery is at-least-once. The demo handlers' side effect (`job_effects`) is written **in the same statement** as the fenced completion, so it commits at most once per job. Real handlers should key their external side effects on the job id. | `JobRepository.complete` |
| **API overload** | With virtual threads Tomcat accepts every connection. `AdmissionControlFilter` caps in-flight queue requests (256) and returns `503 + Retry-After` beyond that, rather than buffering until the heap runs out. (This was found by the load test, which OOM-killed the API before the fix; see RESULTS.md.) | `AdmissionControlFilter` |
| **Graceful shutdown** | On SIGTERM the worker stops claiming, waits up to `WORKER_SHUTDOWN_GRACE` for in-flight jobs, then hands any still-leased jobs straight back to the queue. | `WorkerLoop.stop` |
| **Table churn** | `fillfactor=80` and aggressive per-table autovacuum settings on `jobs`. | `V1__init.sql` |

**Why Postgres and not SQS?** You get transactional enqueue (insert a job in the same transaction as your business data), exact visibility into every job (`SELECT`), arbitrary scheduling (`run_at`), and one fewer moving part. The cost is that throughput is bounded by the database. RESULTS.md shows this setup hitting about 11k no-op jobs/s on a laptop, which is plenty for most workloads, and it lists the next optimization (batched completions).

## Run it locally

Requirements: Java 25, Maven, Docker (Docker Desktop or Colima). k6 and Terraform run through their Docker images, so they don't need installing.

```bash
docker compose up -d --build            # postgres + api + 3 workers
curl -s localhost:8080/jobs -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: order-123' \
     -d '{"type":"flaky","payload":{"failTimes":2},"maxAttempts":5}'
curl -s localhost:8080/stats
curl -s localhost:8080/dlq
```

Demo job types: `noop`, `sleep {"ms":N}`, `flaky {"failTimes":N}` or `{"failRate":0.3}`, `poison`. To add your own, define a `JobHandler` bean.

### Tests

```bash
# Colima users: point Testcontainers at the Colima socket
export DOCKER_HOST=unix://$HOME/.colima/default/docker.sock TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
mvn verify
```

The 22 tests include integration tests against real Postgres (Testcontainers):
- 10,000 jobs × 8 concurrent claimers with no double processing;
- retry and backoff scheduling;
- DLQ after exhausted attempts, and non-retryable failures;
- lease expiry with the stale worker fenced out;
- 50 concurrent enqueues sharing one idempotency key;
- DLQ replay;
- the full HTTP → worker path;
- the dashboard state endpoint, and the demo-only crash and reset actions (refused when demo mode is off).

### Load tests

```bash
RATE=5000 DURATION=30s ./loadtest/run.sh steady     # fixed arrival rate; e2e latency from the DB
PEAK=8000 ./loadtest/run.sh ramp                     # find the ceiling
RATE=1000 ./loadtest/run.sh mixed                    # retries + DLQ under load, per-type checks
KEYS=2000 ./loadtest/run.sh idempotency              # duplicate keys racing
./scripts/drain_bench.sh 4 100000 noop               # worker throughput; scale with --scale worker=N
./scripts/drain_bench.sh 2 40000 sleep 20
./scripts/chaos.sh                                   # kill -9 a worker mid-load
docker compose up -d --scale worker=4                # change the worker count
```

Each run warms up the JVMs, truncates the tables, runs k6, waits for the queue to drain, and prints throughput, latency percentiles and the invariant checks. Results are saved under `loadtest/results/`.

### Metrics

`/actuator/prometheus` on the API (port 8080) and on each worker (port 8081, inside the compose network):
- `jobqueue_e2e_latency_seconds` (histogram)
- `jobqueue_queue_wait_seconds`
- `jobqueue_handler_duration_seconds{type}`
- `jobqueue_jobs_total{outcome=succeeded|retried|dead_lettered|lease_lost}`
- `jobqueue_reaper_total`
- `jobqueue_claim_batch`
- `jobqueue_inflight`
- `jobqueue_api_shed_total`
- `jobqueue_enqueued_total{result=created|deduplicated}`

## Deploy to AWS

`infra/terraform/` provisions:
- a VPC (2 AZs, public and private subnets, NAT);
- **RDS Postgres**, with its password generated into Secrets Manager;
- ECR and an ECS Fargate cluster (ARM64);
- an **API service behind an ALB**;
- a **worker service with CPU target-tracking autoscaling**;
- CloudWatch Logs.

It passes `terraform validate`. **It has not been applied**, and applying it creates billable resources (RDS, NAT gateway, ALB, Fargate).

```bash
cd infra/terraform
terraform init && terraform apply -target=aws_ecr_repository.app     # 1. create the registry
aws ecr get-login-password | docker login --username AWS --password-stdin <ecr_repository_url>
docker buildx build --platform linux/arm64 -t <ecr_repository_url>:latest --push ../..   # 2. push the image
terraform apply                                                        # 3. everything else
BASE_URL=$(terraform output -raw api_url) k6 run ../../loadtest/steady.js                # 4. load-test it
```

Run k6 from an EC2 instance in the same region to get meaningful latency numbers.

## Layout

```
src/main/java/dev/jobqueue/
  api/      JobController (enqueue, status, stats, DLQ), AdmissionControlFilter, DashboardController
  queue/    JobRepository (every state transition as SQL), Job, DeadLetter
  worker/   WorkerLoop, WorkerPresence, NotificationListener, RetryPolicy, JobHandler, handlers/DemoHandlers
src/main/resources/static/index.html   the live dashboard (plain HTML/CSS/JS, no build step)
src/main/resources/db/migration/       V1 queue tables, V2 worker presence
src/test/java/dev/jobqueue/      Testcontainers integration tests
loadtest/   k6 scenarios, run.sh, SQL for latency and invariants, results/
scripts/    drain_bench.sh, chaos.sh
infra/terraform/
docs/       dashboard screenshot
```
