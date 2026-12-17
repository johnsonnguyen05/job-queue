-- Invariants that must hold once the queue has drained. Each row prints ok = t/f.
\pset footer off
WITH s AS (
  SELECT count(*) FILTER (WHERE status IN ('queued', 'running')) AS pending,
         count(*) FILTER (WHERE status = 'succeeded')            AS succeeded,
         count(*) FILTER (WHERE status = 'dead')                 AS dead,
         count(*)                                                AS total
    FROM jobs)
SELECT 'queue drained (queued + running = 0)'          AS invariant, s.pending::text AS value, s.pending = 0 AS ok FROM s
UNION ALL
SELECT 'no lost jobs (succeeded + dead = enqueued)', s.succeeded || ' + ' || s.dead || ' = ' || s.total, s.succeeded + s.dead = s.total FROM s
UNION ALL
SELECT 'one effect per succeeded job', (SELECT count(*) FROM job_effects)::text, (SELECT count(*) FROM job_effects) = s.succeeded FROM s
UNION ALL
SELECT 'zero duplicate completions', (SELECT coalesce(sum(duplicates), 0) FROM job_effects)::text,
       (SELECT coalesce(sum(duplicates), 0) FROM job_effects) = 0 FROM s
UNION ALL
SELECT 'every dead job has a pending DLQ row', (SELECT count(*) FROM dead_letter_jobs WHERE replayed_at IS NULL)::text,
       (SELECT count(*) FROM dead_letter_jobs WHERE replayed_at IS NULL) = s.dead FROM s;
