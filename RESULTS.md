# Load-test results

All numbers below come from runs on 2026-12-17. The raw k6 summaries (`*.json`, `*.k6.txt`) and the SQL reports (`*.sql.txt`) are in [`loadtest/results/`](loadtest/results/).

## Test environment

| | |
|---|---|
| Host | Apple M5 MacBook Air, 10 cores, 16 GB |
| Docker VM | Colima, **6 vCPU / 8 GiB** shared by everything below, k6 included |
| Postgres | 18.7 in a container (2 GiB limit), `synchronous_commit=on`, so every commit is durable |
| API | 1 container: **2 CPU / 1 GiB** limit, 40 DB connections, admission limit 256 in flight |
| Workers | 3 containers by default (640 MiB each), 32 concurrent jobs each, 20 DB connections each |
| Load generator | k6 v2.4.0 in the same Docker network, open-model arrival rate (`constant-arrival-rate`) |
| Warm-up | 10–15 s at 1,000 req/s before each measured run (JIT), then tables truncated |

> **Caveat:** the load generator, API, workers and database all compete for the same 6 vCPUs, and Postgres runs on a laptop SSD. Expect different absolute numbers on AWS (RDS m7g + Fargate). The shape of the results (where the bottlenecks are, how it scales) is what carries over.

## Headline

| | Result |
|---|---|
| **Max sustained throughput, end to end** | **5,000 jobs/s** accepted and processed, with 0 errors and 0 dropped |
| **Enqueue p99 at 5,000 req/s** | **27.7 ms** (median 1.7 ms) |
| **Enqueue p99 at ≤ 4,000 req/s** | **1.7–9.4 ms** |
| **End-to-end p99** (enqueue → job completed) | **5.7 ms** at 1k/s; **20–22 ms** at 2k–5k/s |
| **Worker drain rate, no-op jobs** | **11,500 jobs/s** (one worker; Postgres-bound) |
| **Worker scaling, 20 ms I/O jobs** | 1,449 → 2,898 → 4,143 jobs/s for 1 → 2 → 4 workers |
| **Correctness** | 0 lost jobs and 0 duplicate completions in **every** run, including kill -9 |

## 1. Steady state: throughput and latency vs. offered load (3 workers, no-op jobs)

Each row is a 30 s run at a fixed arrival rate. The **enqueue** columns are from k6 (`POST /jobs`). The **processed** and **e2e** columns are from the `jobs` table (`completed_at − created_at`, jobs that succeeded on their first attempt).

| Offered req/s | Accepted req/s | Errors | Enqueue p50 | Enqueue p95 | **Enqueue p99** | Processed jobs/s | e2e p50 | e2e p95 | **e2e p99** |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 1,000 | 0 % | 0.71 ms | 1.02 ms | **1.73 ms** | 1,001 | 2.7 ms | 4.3 ms | **5.7 ms** |
| 2,000 | 2,007 | 0 % | 0.71 ms | 1.19 ms | **2.29 ms** | 2,009 | 4.1 ms | 12.0 ms | **20.4 ms** |
| 3,000 | 3,000 | 0 % | 0.87 ms | 1.83 ms | **4.64 ms** | 3,002 | 2.7 ms | 11.7 ms | **19.2 ms** |
| 4,000 | 4,000 | 0 % | 1.02 ms | 3.19 ms | **9.36 ms** | 4,003 | 2.2 ms | 12.0 ms | **20.6 ms** |
| **5,000** | **5,000** | **0 %** | 1.66 ms | 16.6 ms | **27.7 ms** | **5,002** | 2.9 ms | 13.3 ms | **21.6 ms** |
| 6,000 | 4,950 | 16.9 % shed (503) | 68.7 ms | 198 ms | 288 ms | 4,954 | 7.6 ms | 20.0 ms | 29.5 ms |
| 7,000 | 4,430 | 34.6 % shed (503) | 69.1 ms | 211 ms | 321 ms | 4,433 | 8.3 ms | 24.4 ms | 37.1 ms |

**Reading it:**
- Up to 5k/s, workers keep pace with arrivals. Processed equals accepted, and the queue never builds a backlog: queue-wait p99 is ≤ 19 ms.
- The knee is the **single API container** (2 vCPU cap) at about 5k req/s. Past it, admission control (`AdmissionControlFilter`) turns away the excess with an immediate `503 + Retry-After` instead of queueing it. Accepted throughput stays near the ceiling, max latency stays under 1 s, and the process stays healthy. Even then the worker side is fine: e2e p99 on accepted jobs stays at 30–37 ms.
- The e2e p50 (2–4 ms) is mostly the wake-up path: commit → `NOTIFY` → worker claims → handler → completion commit.

### Overload behaviour, before and after admission control

The first ramp test (500 → 8,000 req/s) found a real bug. With virtual threads, Tomcat admitted all 4,000 concurrent connections, the requests piled up waiting for 40 DB connections, and the **API was OOM-killed** (exit 137). Every JVM was also sizing its heap to 75% of the whole VM because the containers had no memory limits. Both are fixed (admission control + per-container memory limits). The same ramp afterwards:

| Ramp to 8,000 req/s | Before fix | After fix |
|---|---|---|
| API process | OOM-killed mid-test | survived |
| Failed requests | 3.9 % (connection resets / EOF) | 16.4 %, all fast `503`s from load shedding |
| Max latency | 27 s | 0.93 s |
| Lost or duplicated jobs | 0 | 0 |

## 2. Worker throughput and scaling (drain benchmark)

A backlog is inserted straight into Postgres, then N workers are started and timed until it is empty. Rate = jobs ÷ (last `completed_at` − first `started_at`), which excludes JVM start-up. Each worker runs 32 jobs at a time.

### No-op jobs (pure queue overhead)

| Workers | Jobs | Time | **Jobs/s** |
|---:|---:|---:|---:|
| 1 | 100,000 | 8.69 s | **11,506** |
| 2 | 100,000 | 9.11 s | **10,982** |
| 4 | 100,000 | 10.88 s | **9,190** |
| 4 | 150,000 | 14.64 s | **10,245** |

**The workers aren't the bottleneck here; Postgres is.** During the 4-worker drain, `docker stats` showed Postgres at **~330–350 % CPU** (3.4 of the 6 vCPUs) and each worker at ~30 %. Every job costs a claim (amortised over a batch of up to 32) plus **one durable commit for its completion**. Adding workers only adds contention on the same rows and WAL. See "Next steps" for batched completions.

### I/O-bound jobs (`sleep 20 ms`): the realistic case

| Workers | Jobs | Time | **Jobs/s** | Theoretical max (32 slots ÷ 20 ms × N) | Efficiency |
|---:|---:|---:|---:|---:|---:|
| 1 | 40,000 | 27.61 s | **1,449** | 1,600 | 91 % |
| 2 | 40,000 | 13.80 s | **2,898** | 3,200 | 91 % |
| 4 | 40,000 | 9.65 s | **4,143** | 6,400 | 65 % |

Scaling from 1 to 2 workers is linear. At 4 workers, 4 JVMs + Postgres + Docker share 6 vCPUs, so efficiency drops. On separate Fargate tasks the 4-worker number should be much closer to linear.

## 3. Failure handling under load (`mixed_failures.js`, 1,000 req/s × 60 s, 3 workers)

Mix: 80% `noop`; 15% `flaky` failing its first 0–3 attempts (`maxAttempts` 5); 5% `poison` that always fails (`maxAttempts` 3). Retry backoff: full jitter, base 200 ms, cap 30 s.

| Type | Final status | Jobs | Attempts (min–max) |
|---|---|---:|---|
| noop | succeeded | 47,912 | 1–1 |
| flaky | succeeded | 9,051 | 1–4 |
| poison | **dead → DLQ** | 3,038 | 3–3 |

| Check (SQL, `verify_mixed.sql`) | |
|---|---|
| every noop succeeded on attempt 1 | ✅ |
| every flaky job succeeded on exactly attempt `failTimes + 1`, so no retry was skipped or repeated | ✅ |
| every poison job is dead after exactly 3 attempts and has a DLQ row with its 3-entry error history | ✅ |
| the DLQ holds nothing but poison jobs | ✅ |
| enqueue p99 while retries and DLQ moves happen | **1.37 ms** |
| e2e p99 (first-attempt successes) | **4.8 ms** |

## 4. Idempotency under concurrency (`idempotency.js`)

200 VUs sent 20,000 `POST /jobs` requests, each with an `Idempotency-Key` drawn at random from a pool of 2,000. The same key is routinely in flight from several VUs at once.

| | Expected | Observed |
|---|---:|---:|
| `201 Created` | 2,000 | **2,000** |
| `200 OK` + `Idempotent-Replayed: true` | 18,000 | **18,000** |
| Any other status | 0 | **0** |
| Rows in `jobs` | 2,000 | **2,000** |
| Jobs processed | 2,000 | **2,000** (0 duplicates) |
| Throughput / p99 | | 11,532 req/s / 67.5 ms |

## 5. Crash recovery (`scripts/chaos.sh`)

Load: 500 jobs/s of `sleep 200 ms` for 40 s. Workers use a 10 s lease and a 2 s reaper interval. After 15 s, one worker was killed with **SIGKILL** while it held 32 leased jobs.

| | |
|---|---|
| Jobs orphaned by the killed worker | 32 |
| Reaper log | `reaper: requeued 32 and dead-lettered 0 jobs with expired leases` |
| Orphaned jobs that later succeeded on another worker | **32 / 32** |
| Lost jobs (`succeeded + dead = enqueued`) | **0** (20,001 + 0 = 20,001) |
| Duplicate completions | **0** |

Graceful shutdown (SIGTERM, `docker stop`) was also checked during load with 2 s jobs. The worker logged `stopping; 32 jobs in flight`, finished all 32 within the grace period, and no lease had to expire. Every invariant held after the drain.

## Invariants checked after every run

`loadtest/verify.sql` runs automatically at the end of every `run.sh` / `drain_bench.sh` / `chaos.sh` run, and the run fails if any check is false. **They held in every run above.**

1. Queue drained: `queued + running = 0`.
2. No lost jobs: `succeeded + dead = total enqueued`.
3. Exactly one recorded effect per succeeded job.
4. Zero duplicate completions (`job_effects.duplicates = 0`). The fenced completion was never bypassed.
5. Every dead job has a pending DLQ row.

## Next steps the data points to

1. **Batch completions.** The no-op ceiling (~11k jobs/s) is Postgres committing one completion per job. Buffering completions for a few ms and flushing them in one `UPDATE … FROM unnest(ids, attempts)` would cut commits per job by roughly the batch size. The trade-off is a few ms of added e2e latency.
2. **Scale the API horizontally.** The enqueue ceiling is one 2-vCPU API container. The Terraform already runs 2 API tasks behind an ALB.
3. **Partition or archive finished jobs.** `succeeded` rows stay in `jobs` forever here. In production, move them to a time-partitioned history table (or `DELETE … RETURNING` into it), so the hot table and its indexes stay small.
4. **Autoscale workers on queue depth** (a CloudWatch metric from `/stats`) rather than CPU, since I/O-bound workers saturate their concurrency long before their CPU.
