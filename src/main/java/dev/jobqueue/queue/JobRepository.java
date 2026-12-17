package dev.jobqueue.queue;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * All queue state transitions, each a single atomic SQL statement (or one small transaction).
 *
 * <pre>
 *   enqueue ──► queued ──claim──► running ──complete──► succeeded
 *                 ▲                  │
 *                 └──fail (retry)────┤
 *                 └──lease expired───┤ (reaper)
 *                                    └──fail (exhausted / non-retryable)──► dead ──► dead_letter_jobs
 *   dead ──replay──► queued
 * </pre>
 *
 * <p>Every transition out of {@code running} is <b>fenced</b>: it only applies if the row is
 * still {@code running}, still leased by the caller, and still on the same attempt number.
 * A worker whose lease expired and whose job was re-claimed elsewhere therefore cannot
 * complete, retry or dead-letter it.
 */
@Repository
public class JobRepository {

    private static final int MAX_ERROR_LENGTH = 2000;

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;

    public JobRepository(JdbcClient jdbc, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.tx = tx;
    }

    // ---------------------------------------------------------------- enqueue

    public record NewJob(String type, String payloadJson, int maxAttempts, String idempotencyKey, Instant runAt) {}

    public record EnqueueResult(Job job, boolean created) {}

    /**
     * Inserts a job. With an idempotency key, a repeat request returns the existing job
     * ({@code created == false}) rather than a second row, even when the duplicates race.
     */
    public EnqueueResult enqueue(NewJob req, boolean notify) {
        Optional<Job> inserted = jdbc.sql("""
                INSERT INTO jobs (id, idempotency_key, type, payload, max_attempts, run_at)
                VALUES (:id, :key, :type, CAST(:payload AS jsonb), :maxAttempts, COALESCE(:runAt, clock_timestamp()))
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING *
                """)
                .param("id", UUID.randomUUID())
                .param("key", req.idempotencyKey())
                .param("type", req.type())
                .param("payload", req.payloadJson())
                .param("maxAttempts", req.maxAttempts())
                .param("runAt", req.runAt() == null ? null : OffsetDateTime.ofInstant(req.runAt(), java.time.ZoneOffset.UTC))
                .query(JOB_MAPPER)
                .optional();

        if (inserted.isPresent()) {
            if (notify) notifyWorkers();
            return new EnqueueResult(inserted.get(), true);
        }
        // Conflict. ON CONFLICT DO NOTHING waits for a racing insert to commit, and this
        // separate statement takes a fresh snapshot, so the winning row is always visible.
        Job existing = jdbc.sql("SELECT * FROM jobs WHERE idempotency_key = :key")
                .param("key", req.idempotencyKey())
                .query(JOB_MAPPER)
                .single();
        return new EnqueueResult(existing, false);
    }

    public void notifyWorkers() {
        jdbc.sql("SELECT pg_notify('job_enqueued', '')").query().singleValue();
    }

    // ---------------------------------------------------------------- claim

    /**
     * Atomically leases up to {@code limit} due jobs to {@code workerId}. SKIP LOCKED makes
     * concurrent claimers take disjoint rows instead of blocking on each other.
     */
    public List<Job> claim(String workerId, int limit, Duration lease) {
        return jdbc.sql("""
                UPDATE jobs j
                   SET status       = 'running',
                       attempts     = j.attempts + 1,
                       locked_by    = :worker,
                       locked_until = clock_timestamp() + make_interval(secs => :leaseSecs),
                       started_at   = COALESCE(j.started_at, clock_timestamp())
                 WHERE j.id IN (
                       SELECT id FROM jobs
                        WHERE status = 'queued' AND run_at <= clock_timestamp()
                        ORDER BY run_at
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED)
                RETURNING j.*
                """)
                .param("worker", workerId)
                .param("leaseSecs", lease.toMillis() / 1000.0)
                .param("limit", limit)
                .query(JOB_MAPPER)
                .list();
    }

    // ---------------------------------------------------------------- complete

    public record Completion(Instant createdAt, Instant startedAt, Instant completedAt) {}

    /**
     * Marks the job succeeded and records its side effect in the same statement, and so the
     * same transaction. Returns empty if the fence rejected us (the lease was lost).
     */
    public Optional<Completion> complete(Job job, String workerId) {
        return jdbc.sql("""
                WITH done AS (
                    UPDATE jobs
                       SET status = 'succeeded', completed_at = clock_timestamp(),
                           locked_by = NULL, locked_until = NULL
                     WHERE id = :id AND status = 'running'
                       AND locked_by = :worker AND attempts = :attempt
                    RETURNING id, attempts, created_at, started_at, completed_at
                ), effect AS (
                    INSERT INTO job_effects (job_id, worker_id, attempt)
                    SELECT id, :worker, attempts FROM done
                    ON CONFLICT (job_id) DO UPDATE SET duplicates = job_effects.duplicates + 1
                )
                SELECT created_at, started_at, completed_at FROM done
                """)
                .param("id", job.id())
                .param("worker", workerId)
                .param("attempt", job.attempts())
                .query((rs, n) -> new Completion(ts(rs, "created_at"), ts(rs, "started_at"), ts(rs, "completed_at")))
                .optional();
    }

    // ---------------------------------------------------------------- fail

    public enum FailOutcome { RETRY_SCHEDULED, DEAD_LETTERED, LEASE_LOST }

    /**
     * Records a failed attempt. If it can be retried and attempts remain, the job goes back to
     * {@code queued} with {@code run_at} pushed out by {@code retryDelay}. Otherwise it is moved
     * to the DLQ.
     */
    public FailOutcome fail(Job job, String workerId, String error, boolean retryable, Duration retryDelay) {
        String err = truncate(error);
        if (retryable && job.attempts() < job.maxAttempts()) {
            int n = jdbc.sql("""
                    UPDATE jobs
                       SET status = 'queued',
                           run_at = clock_timestamp() + make_interval(secs => :delaySecs),
                           locked_by = NULL, locked_until = NULL,
                           last_error = :err,
                           errors = errors || jsonb_build_array(jsonb_build_object(
                               'attempt', attempts, 'worker', :worker, 'error', :err, 'at', clock_timestamp()))
                     WHERE id = :id AND status = 'running'
                       AND locked_by = :worker AND attempts = :attempt
                    """)
                    .param("delaySecs", retryDelay.toMillis() / 1000.0)
                    .param("err", err)
                    .param("worker", workerId)
                    .param("id", job.id())
                    .param("attempt", job.attempts())
                    .update();
            return n == 1 ? FailOutcome.RETRY_SCHEDULED : FailOutcome.LEASE_LOST;
        }
        int n = jdbc.sql("""
                WITH d AS (
                    UPDATE jobs
                       SET status = 'dead', completed_at = clock_timestamp(),
                           locked_by = NULL, locked_until = NULL,
                           last_error = :err,
                           errors = errors || jsonb_build_array(jsonb_build_object(
                               'attempt', attempts, 'worker', :worker, 'error', :err, 'at', clock_timestamp()))
                     WHERE id = :id AND status = 'running'
                       AND locked_by = :worker AND attempts = :attempt
                    RETURNING *
                )
                INSERT INTO dead_letter_jobs (job_id, type, payload, idempotency_key, attempts, errors, last_error)
                SELECT id, type, payload, idempotency_key, attempts, errors, last_error FROM d
                """)
                .param("err", err)
                .param("worker", workerId)
                .param("id", job.id())
                .param("attempt", job.attempts())
                .update();
        return n == 1 ? FailOutcome.DEAD_LETTERED : FailOutcome.LEASE_LOST;
    }

    // ---------------------------------------------------------------- reaper

    public record ReapResult(int requeued, int deadLettered) {}

    /**
     * Takes back jobs whose lease expired, for example because the worker crashed. Jobs with
     * attempts left go back to the queue; the rest go to the DLQ. SKIP LOCKED plus the
     * conditional WHERE make it safe for every worker to run this at once.
     */
    public ReapResult reapExpiredLeases(int limit) {
        int requeued = jdbc.sql("""
                UPDATE jobs
                   SET status = 'queued', run_at = clock_timestamp(),
                       last_error = 'lease expired (held by ' || locked_by || ')',
                       errors = errors || jsonb_build_array(jsonb_build_object(
                           'attempt', attempts, 'worker', locked_by, 'error', 'lease expired', 'at', clock_timestamp())),
                       locked_by = NULL, locked_until = NULL
                 WHERE id IN (
                       SELECT id FROM jobs
                        WHERE status = 'running' AND locked_until < clock_timestamp()
                          AND attempts < max_attempts
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED)
                   AND status = 'running' AND locked_until < clock_timestamp()
                """)
                .param("limit", limit)
                .update();
        int dead = jdbc.sql("""
                WITH d AS (
                    UPDATE jobs
                       SET status = 'dead', completed_at = clock_timestamp(),
                           last_error = 'lease expired on final attempt (held by ' || locked_by || ')',
                           errors = errors || jsonb_build_array(jsonb_build_object(
                               'attempt', attempts, 'worker', locked_by, 'error', 'lease expired', 'at', clock_timestamp())),
                           locked_by = NULL, locked_until = NULL
                     WHERE id IN (
                           SELECT id FROM jobs
                            WHERE status = 'running' AND locked_until < clock_timestamp()
                              AND attempts >= max_attempts
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED)
                       AND status = 'running' AND locked_until < clock_timestamp()
                    RETURNING *
                )
                INSERT INTO dead_letter_jobs (job_id, type, payload, idempotency_key, attempts, errors, last_error)
                SELECT id, type, payload, idempotency_key, attempts, errors, last_error FROM d
                """)
                .param("limit", limit)
                .update();
        return new ReapResult(requeued, dead);
    }

    // ---------------------------------------------------------------- DLQ

    public List<DeadLetter> listDeadLetters(int limit, boolean includeReplayed) {
        return jdbc.sql("""
                SELECT * FROM dead_letter_jobs
                 WHERE (:all OR replayed_at IS NULL)
                 ORDER BY failed_at DESC
                 LIMIT :limit
                """)
                .param("all", includeReplayed)
                .param("limit", limit)
                .query(DLQ_MAPPER)
                .list();
    }

    /**
     * Puts a dead job back on the queue with its attempts reset. It keeps the same job id,
     * so its idempotency key still points to it. Returns empty if the entry is unknown or
     * was already replayed.
     */
    public Optional<Job> replay(long deadLetterId, Integer maxAttempts) {
        Optional<Job> job = tx.execute(status -> {
            Optional<UUID> jobId = jdbc.sql("""
                    UPDATE dead_letter_jobs SET replayed_at = clock_timestamp()
                     WHERE id = :id AND replayed_at IS NULL
                    RETURNING job_id
                    """)
                    .param("id", deadLetterId)
                    .query(UUID.class)
                    .optional();
            if (jobId.isEmpty()) return Optional.<Job>empty();
            Optional<Job> requeued = jdbc.sql("""
                    UPDATE jobs
                       SET status = 'queued', attempts = 0, run_at = clock_timestamp(),
                           max_attempts = COALESCE(:maxAttempts, max_attempts),
                           locked_by = NULL, locked_until = NULL, completed_at = NULL
                     WHERE id = :id AND status = 'dead'
                    RETURNING *
                    """)
                    .param("maxAttempts", maxAttempts)
                    .param("id", jobId.get())
                    .query(JOB_MAPPER)
                    .optional();
            if (requeued.isEmpty()) status.setRollbackOnly();
            return requeued;
        });
        job.ifPresent(j -> notifyWorkers());
        return job;
    }

    // ---------------------------------------------------------------- reads

    public Optional<Job> find(UUID id) {
        return jdbc.sql("SELECT * FROM jobs WHERE id = :id").param("id", id).query(JOB_MAPPER).optional();
    }

    public Map<String, Long> countsByStatus() {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (JobStatus s : JobStatus.values()) counts.put(s.name(), 0L);
        jdbc.sql("SELECT status, count(*) AS n FROM jobs GROUP BY status")
                .query((ResultSet rs) -> {
                    counts.put(rs.getString("status"), rs.getLong("n"));
                });
        counts.put("dead_letter_pending", jdbc.sql(
                "SELECT count(*) FROM dead_letter_jobs WHERE replayed_at IS NULL").query(Long.class).single());
        return counts;
    }

    // ---------------------------------------------------------------- mapping

    static final RowMapper<Job> JOB_MAPPER = (rs, n) -> new Job(
            rs.getObject("id", UUID.class),
            rs.getString("idempotency_key"),
            rs.getString("type"),
            rs.getString("payload"),
            JobStatus.valueOf(rs.getString("status")),
            rs.getInt("attempts"),
            rs.getInt("max_attempts"),
            ts(rs, "run_at"),
            rs.getString("locked_by"),
            ts(rs, "locked_until"),
            rs.getString("last_error"),
            rs.getString("errors"),
            ts(rs, "created_at"),
            ts(rs, "started_at"),
            ts(rs, "completed_at"));

    static final RowMapper<DeadLetter> DLQ_MAPPER = (rs, n) -> new DeadLetter(
            rs.getLong("id"),
            rs.getObject("job_id", UUID.class),
            rs.getString("type"),
            rs.getString("payload"),
            rs.getString("idempotency_key"),
            rs.getInt("attempts"),
            rs.getString("errors"),
            rs.getString("last_error"),
            ts(rs, "failed_at"),
            ts(rs, "replayed_at"));

    private static Instant ts(ResultSet rs, String col) throws SQLException {
        OffsetDateTime t = rs.getObject(col, OffsetDateTime.class);
        return t == null ? null : t.toInstant();
    }

    private static String truncate(String s) {
        if (s == null) return null;
        return s.length() <= MAX_ERROR_LENGTH ? s : s.substring(0, MAX_ERROR_LENGTH);
    }
}
