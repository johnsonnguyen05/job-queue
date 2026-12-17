-- Per-type outcomes for the mixed-failure scenario.
\pset footer off
SELECT type, status, count(*) AS jobs, min(attempts) AS min_attempts, max(attempts) AS max_attempts
  FROM jobs GROUP BY type, status ORDER BY type, status;

SELECT 'noop: all succeeded on attempt 1' AS check,
       bool_and(status = 'succeeded' AND attempts = 1) AS ok FROM jobs WHERE type = 'noop'
UNION ALL
SELECT 'flaky: all succeeded on attempt failTimes+1',
       bool_and(status = 'succeeded' AND attempts = (payload->>'failTimes')::int + 1) FROM jobs WHERE type = 'flaky'
UNION ALL
SELECT 'poison: all dead after 3 attempts, each with a DLQ row',
       bool_and(j.status = 'dead' AND j.attempts = 3 AND d.job_id IS NOT NULL)
  FROM jobs j LEFT JOIN dead_letter_jobs d ON d.job_id = j.id WHERE j.type = 'poison'
UNION ALL
SELECT 'DLQ holds only poison jobs',
       coalesce(bool_and(type = 'poison'), true) FROM dead_letter_jobs;
