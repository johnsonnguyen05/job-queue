package dev.jobqueue.worker;

import dev.jobqueue.config.QueueProperties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Publishes this worker's liveness and counters to the {@code workers} table once a second,
 * for the dashboard. A crashed worker stops updating its row; a graceful shutdown deletes it.
 *
 * <p>In demo mode only, the heartbeat also checks a kill flag the dashboard can set. If it is
 * set, the worker halts on the spot (like {@code kill -9}): no graceful shutdown and no lease
 * release, so the dashboard can show crash recovery by the lease reaper.
 */
@Component
@ConditionalOnProperty(name = "queue.worker-enabled", havingValue = "true", matchIfMissing = true)
public class WorkerPresence implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerPresence.class);

    private final JdbcClient jdbc;
    private final WorkerLoop worker;
    private final QueueProperties props;
    private ScheduledExecutorService scheduler;
    private volatile boolean running;
    private long beats;

    /** What "crash" means. Replaceable in tests, which must not halt the test JVM. */
    Runnable crash = () -> {
        System.err.println("demo: crash requested from dashboard; halting without cleanup");
        System.err.flush();
        Runtime.getRuntime().halt(137);
    };

    public WorkerPresence(JdbcClient jdbc, WorkerLoop worker, QueueProperties props) {
        this.jdbc = jdbc;
        this.worker = worker;
        this.props = props;
    }

    @Override
    public void start() {
        running = true;
        scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("presence").daemon().factory());
        scheduler.scheduleWithFixedDelay(this::beat, 0, 1, TimeUnit.SECONDS);
    }

    void beat() {
        try {
            WorkerLoop.Snapshot s = worker.snapshot();
            boolean killRequested = jdbc.sql("""
                    INSERT INTO workers (worker_id, concurrency, in_flight, succeeded, failed, reaped)
                    VALUES (:id, :concurrency, :inFlight, :succeeded, :failed, :reaped)
                    ON CONFLICT (worker_id) DO UPDATE
                       SET last_seen = clock_timestamp(), in_flight = EXCLUDED.in_flight,
                           succeeded = EXCLUDED.succeeded, failed = EXCLUDED.failed, reaped = EXCLUDED.reaped
                    RETURNING kill_requested
                    """)
                    .param("id", worker.workerId())
                    .param("concurrency", s.concurrency())
                    .param("inFlight", s.inFlight())
                    .param("succeeded", s.succeeded())
                    .param("failed", s.failed())
                    .param("reaped", s.reaped())
                    .query(Boolean.class)
                    .single();
            if (killRequested && props.demoMode()) {
                log.warn("demo: crash requested from the dashboard; halting with {} jobs in flight", s.inFlight());
                crash.run();
            }
            if (++beats % 60 == 0) {
                jdbc.sql("DELETE FROM workers WHERE last_seen < clock_timestamp() - interval '10 minutes'").update();
            }
        } catch (RuntimeException e) {
            log.debug("presence heartbeat failed: {}", e.toString());
        }
    }

    @Override
    public void stop() {
        running = false;
        if (scheduler != null) scheduler.shutdownNow();
        try {
            jdbc.sql("DELETE FROM workers WHERE worker_id = :id").param("id", worker.workerId()).update();
        } catch (RuntimeException e) {
            log.debug("could not remove presence row: {}", e.toString());
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
