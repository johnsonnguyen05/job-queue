-- Worker-side numbers for the last run (tables are truncated before each run).
-- e2e = created_at → completed_at for jobs that succeeded on the first attempt
-- (retried jobs include deliberate backoff, so they are reported separately).
\pset footer off
SELECT count(*)                                                                      AS jobs_succeeded_first_try,
       round(extract(epoch FROM max(completed_at) - min(started_at))::numeric, 2)    AS processing_span_s,
       round((count(*) / nullif(extract(epoch FROM max(completed_at) - min(started_at)), 0))::numeric, 1)
                                                                                     AS processed_jobs_per_s,
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at) * 1000)::numeric, 1) AS e2e_p50_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at) * 1000)::numeric, 1) AS e2e_p95_ms,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at) * 1000)::numeric, 1) AS e2e_p99_ms,
       round(max(extract(epoch FROM completed_at - created_at) * 1000)::numeric, 1)  AS e2e_max_ms,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at) * 1000)::numeric, 1)   AS queue_wait_p99_ms
  FROM jobs
 WHERE status = 'succeeded' AND attempts = 1;
