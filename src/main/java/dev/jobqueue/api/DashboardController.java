package dev.jobqueue.api;

import dev.jobqueue.config.QueueProperties;
import dev.jobqueue.queue.DeadLetter;
import dev.jobqueue.queue.JobRepository;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Backs the dashboard at {@code /}. One read endpoint returns everything the page draws, so
 * the page polls once a second. The two write endpoints (crash a worker, reset tables) only
 * work when {@code DEMO_MODE=true} and are rate-limited.
 */
@RestController
@RequestMapping("/dashboard")
@ConditionalOnProperty(name = "queue.api-enabled", havingValue = "true", matchIfMissing = true)
public class DashboardController {

    public record Counts(long waiting, long retryWaiting, long running, long succeeded, long dead) {}

    public record WorkerView(String workerId, Instant startedAt, double secondsSinceSeen, int concurrency,
                             int inFlight, long succeeded, long failed, long reaped,
                             long leasesHeld, Double leaseExpiresInSeconds, boolean killRequested) {}

    public record State(Instant serverTime, boolean demoMode, long leaseSeconds, Counts counts,
                        List<WorkerView> workers, long reapedTotal, List<DeadLetter> deadLetters) {}

    private static final long KILL_GAP_MS = 3_000, RESET_GAP_MS = 2_000;

    private final JdbcClient jdbc;
    private final JobRepository repo;
    private final QueueProperties props;
    private final AtomicLong lastKill = new AtomicLong(), lastReset = new AtomicLong();

    public DashboardController(JdbcClient jdbc, JobRepository repo, QueueProperties props) {
        this.jdbc = jdbc;
        this.repo = repo;
        this.props = props;
    }

    @GetMapping("/state")
    public State state() {
        Counts counts = jdbc.sql("""
                SELECT count(*) FILTER (WHERE status = 'queued' AND attempts = 0) AS waiting,
                       count(*) FILTER (WHERE status = 'queued' AND attempts > 0) AS retry_waiting,
                       count(*) FILTER (WHERE status = 'running')                 AS running,
                       count(*) FILTER (WHERE status = 'succeeded')               AS succeeded,
                       count(*) FILTER (WHERE status = 'dead')                    AS dead
                  FROM jobs
                """)
                .query((rs, n) -> new Counts(rs.getLong("waiting"), rs.getLong("retry_waiting"),
                        rs.getLong("running"), rs.getLong("succeeded"), rs.getLong("dead")))
                .single();

        // Workers seen in the last 15 seconds, plus any worker that still holds leases (a crashed
        // worker's jobs stay leased to it until the reaper takes them back).
        List<WorkerView> workers = jdbc.sql("""
                WITH leases AS (
                    SELECT locked_by, count(*) AS held,
                           extract(epoch FROM min(locked_until) - clock_timestamp())::float8 AS expires_in
                      FROM jobs WHERE status = 'running' GROUP BY locked_by
                )
                SELECT w.*, extract(epoch FROM clock_timestamp() - w.last_seen)::float8 AS seen_ago,
                       coalesce(l.held, 0) AS held, l.expires_in
                  FROM workers w LEFT JOIN leases l ON l.locked_by = w.worker_id
                 WHERE w.last_seen > clock_timestamp() - interval '15 seconds' OR l.held > 0
                 ORDER BY w.started_at, w.worker_id
                """)
                .query((rs, n) -> new WorkerView(
                        rs.getString("worker_id"),
                        rs.getObject("started_at", java.time.OffsetDateTime.class).toInstant(),
                        rs.getDouble("seen_ago"),
                        rs.getInt("concurrency"),
                        rs.getInt("in_flight"),
                        rs.getLong("succeeded"),
                        rs.getLong("failed"),
                        rs.getLong("reaped"),
                        rs.getLong("held"),
                        (Double) rs.getObject("expires_in", Double.class),
                        rs.getBoolean("kill_requested")))
                .list();

        long reapedTotal = jdbc.sql("SELECT coalesce(sum(reaped), 0) FROM workers").query(Long.class).single();

        return new State(Instant.now(), props.demoMode(), props.lease().toSeconds(), counts, workers,
                reapedTotal, repo.listDeadLetters(8, false));
    }

    /** Demo only: the worker halts on its next heartbeat (within ~1 s), holding its leases. */
    @PostMapping("/workers/{workerId}/crash")
    public void crash(@PathVariable String workerId) {
        requireDemoMode();
        rateLimit(lastKill, KILL_GAP_MS, "one crash every 3 seconds");
        int n = jdbc.sql("""
                UPDATE workers SET kill_requested = true
                 WHERE worker_id = :id AND last_seen > clock_timestamp() - interval '5 seconds'
                """)
                .param("id", workerId)
                .update();
        if (n == 0) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "no live worker " + workerId);
    }

    /** Demo only: empties the queue tables. Worker presence rows are kept. */
    @PostMapping("/reset")
    public void reset() {
        requireDemoMode();
        rateLimit(lastReset, RESET_GAP_MS, "one reset every 2 seconds");
        jdbc.sql("TRUNCATE dead_letter_jobs, job_effects, jobs").update();
    }

    private void requireDemoMode() {
        if (!props.demoMode()) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "demo actions are off; start the app with DEMO_MODE=true");
        }
    }

    private static void rateLimit(AtomicLong last, long gapMs, String rule) {
        long now = System.currentTimeMillis(), prev = last.get();
        if (now - prev < gapMs || !last.compareAndSet(prev, now)) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "slow down: " + rule);
        }
    }
}
