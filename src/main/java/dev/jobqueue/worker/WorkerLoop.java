package dev.jobqueue.worker;

import dev.jobqueue.config.QueueProperties;
import dev.jobqueue.queue.Job;
import dev.jobqueue.queue.JobRepository;
import dev.jobqueue.queue.JobRepository.Completion;
import dev.jobqueue.queue.JobRepository.FailOutcome;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The worker. One loop thread claims jobs in batches sized to the free execution slots and
 * hands each job to a virtual thread.
 *
 * <ul>
 *   <li>Back-pressure: a semaphore of {@code concurrency} permits. The loop never claims more
 *       jobs than it can start right away, so claimed jobs do not sit waiting while their
 *       lease runs down.</li>
 *   <li>Idle behaviour: when nothing is claimable, the loop sleeps with exponential backoff
 *       (pollMin → pollMax). A LISTEN/NOTIFY wake-up cuts the sleep short.</li>
 *   <li>Heartbeat: every lease/3 it extends the leases of its in-flight jobs, so a long job
 *       is not reaped while its worker is healthy.</li>
 *   <li>Reaper: every reaperInterval it takes back expired leases left by dead workers.</li>
 *   <li>Shutdown: it stops claiming, waits shutdownGrace for in-flight jobs, then releases
 *       any jobs still leased back to the queue.</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(name = "queue.worker-enabled", havingValue = "true", matchIfMissing = true)
public class WorkerLoop implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerLoop.class);

    private final JobRepository repo;
    private final JdbcClient jdbc;
    private final QueueProperties props;
    private final WakeSignal wake;
    private final ObjectMapper mapper;
    private final Map<String, JobHandler> handlers;
    private final String workerId;

    private final Semaphore slots;
    private final ConcurrentHashMap<java.util.UUID, Boolean> inFlight = new ConcurrentHashMap<>();
    private ExecutorService executor;
    private ScheduledExecutorService scheduler;
    private Thread loopThread;
    private volatile boolean running;

    // metrics
    private final Timer e2eLatency;
    private final Timer queueWait;
    private final DistributionSummary claimBatch;
    private final Counter succeeded, retried, deadLettered, leaseLost, reaperRequeued, reaperDead;
    private final MeterRegistry meters;

    public WorkerLoop(JobRepository repo, JdbcClient jdbc, QueueProperties props, WakeSignal wake,
                      ObjectMapper mapper, List<JobHandler> handlerList, MeterRegistry meters) {
        this.repo = repo;
        this.jdbc = jdbc;
        this.props = props;
        this.wake = wake;
        this.mapper = mapper;
        this.handlers = handlerList.stream().collect(Collectors.toMap(JobHandler::type, Function.identity()));
        this.workerId = props.workerId();
        this.slots = new Semaphore(props.concurrency());
        this.meters = meters;

        this.e2eLatency = Timer.builder("jobqueue.e2e.latency")
                .description("created_at → completed_at for succeeded jobs")
                .publishPercentileHistogram().register(meters);
        this.queueWait = Timer.builder("jobqueue.queue.wait")
                .description("created_at → first claim")
                .publishPercentileHistogram().register(meters);
        this.claimBatch = DistributionSummary.builder("jobqueue.claim.batch").register(meters);
        this.succeeded = outcome("succeeded");
        this.retried = outcome("retried");
        this.deadLettered = outcome("dead_lettered");
        this.leaseLost = outcome("lease_lost");
        this.reaperRequeued = Counter.builder("jobqueue.reaper").tag("action", "requeued").register(meters);
        this.reaperDead = Counter.builder("jobqueue.reaper").tag("action", "dead_lettered").register(meters);
        meters.gauge("jobqueue.inflight", inFlight, Map::size);
    }

    private Counter outcome(String o) {
        return Counter.builder("jobqueue.jobs").tag("outcome", o).register(meters);
    }

    public String workerId() {
        return workerId;
    }

    /** Live counters for the presence heartbeat. */
    public record Snapshot(int concurrency, int inFlight, long succeeded, long failed, long reaped) {}

    public Snapshot snapshot() {
        return new Snapshot(props.concurrency(), inFlight.size(), (long) succeeded.count(),
                (long) (retried.count() + deadLettered.count()), (long) (reaperRequeued.count() + reaperDead.count()));
    }

    // ------------------------------------------------------------------ lifecycle

    @Override
    public void start() {
        running = true;
        executor = Executors.newVirtualThreadPerTaskExecutor();
        scheduler = Executors.newScheduledThreadPool(1, Thread.ofPlatform().name("worker-sched").daemon().factory());
        long hb = Math.max(1000, props.lease().toMillis() / 3);
        scheduler.scheduleWithFixedDelay(this::heartbeat, hb, hb, TimeUnit.MILLISECONDS);
        long reap = props.reaperInterval().toMillis();
        scheduler.scheduleWithFixedDelay(this::reap, reap, reap, TimeUnit.MILLISECONDS);
        loopThread = Thread.ofPlatform().name("worker-loop").start(this::loop);
        log.info("worker {} started: concurrency={} batch={} lease={}", workerId, props.concurrency(),
                props.maxClaimBatch(), props.lease());
    }

    @Override
    public void stop() {
        if (!running) return;
        running = false;
        log.info("worker {} stopping; {} jobs in flight", workerId, inFlight.size());
        loopThread.interrupt();
        try {
            loopThread.join(5000);
            executor.shutdown();
            if (!executor.awaitTermination(props.shutdownGrace().toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("grace period over; releasing {} leased jobs", inFlight.size());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        scheduler.shutdownNow();
        releaseLeases();
        executor.shutdownNow();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    // ------------------------------------------------------------------ main loop

    private void loop() {
        Duration idle = props.pollMin();
        while (running) {
            try {
                slots.acquire();                     // wait for at least one free slot
                int free = 1 + slots.drainPermits();
                int want = Math.min(free, props.maxClaimBatch());
                if (free > want) slots.release(free - want);

                List<Job> jobs;
                try {
                    jobs = repo.claim(workerId, want, props.lease());
                } catch (RuntimeException e) {
                    slots.release(want);
                    throw e;
                }
                if (jobs.size() < want) slots.release(want - jobs.size());

                if (jobs.isEmpty()) {
                    wake.await(idle);
                    idle = min(idle.multipliedBy(2), props.pollMax());
                    continue;
                }
                idle = props.pollMin();
                claimBatch.record(jobs.size());
                for (Job job : jobs) {
                    inFlight.put(job.id(), Boolean.TRUE);
                    if (job.attempts() == 1 && job.startedAt() != null) {
                        queueWait.record(Duration.between(job.createdAt(), job.startedAt()));
                    }
                    executor.execute(() -> {
                        try {
                            process(job);
                        } finally {
                            inFlight.remove(job.id());
                            slots.release();
                        }
                    });
                }
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                if (!running) return;
                log.error("worker loop error (database down?); backing off {}", props.pollMax(), e);
                sleepQuietly(props.pollMax());
            }
        }
    }

    // ------------------------------------------------------------------ execution

    void process(Job job) {
        JobHandler handler = handlers.get(job.type());
        Throwable failure = null;
        try {
            if (handler == null) throw new NonRetryableException("no handler registered for type '" + job.type() + "'");
            JsonNode payload = mapper.readTree(job.payload());
            Timer.Sample sample = Timer.start(meters);
            try {
                handler.handle(job, payload);
            } finally {
                sample.stop(meters.timer("jobqueue.handler.duration", "type", job.type()));
            }
        } catch (Throwable t) {
            if (t instanceof InterruptedException) Thread.currentThread().interrupt();
            failure = t;
        }

        // Record the outcome. If the database is unreachable here we only log: the lease
        // expires and the reaper re-queues the job, so it is never lost.
        try {
            if (failure == null) {
                Optional<Completion> done = repo.complete(job, workerId);
                if (done.isPresent()) {
                    succeeded.increment();
                    e2eLatency.record(Duration.between(done.get().createdAt(), done.get().completedAt()));
                } else {
                    leaseLost.increment();
                    log.warn("job {} finished but our lease was lost; result discarded (another attempt owns it)", job.id());
                }
                return;
            }
            boolean retryable = !(failure instanceof NonRetryableException);
            Duration delay = RetryPolicy.delay(job.attempts(), props.retryBase(), props.retryCap());
            String msg = failure.getClass().getSimpleName() + ": " + failure.getMessage();
            FailOutcome outcome = repo.fail(job, workerId, msg, retryable, delay);
            switch (outcome) {
                case RETRY_SCHEDULED -> {
                    retried.increment();
                    log.debug("job {} attempt {}/{} failed, retry in {}: {}", job.id(), job.attempts(), job.maxAttempts(), delay, msg);
                }
                case DEAD_LETTERED -> {
                    deadLettered.increment();
                    log.info("job {} ({}) dead-lettered after {} attempt(s): {}", job.id(), job.type(), job.attempts(), msg);
                }
                case LEASE_LOST -> leaseLost.increment();
            }
        } catch (RuntimeException e) {
            log.error("could not record result for job {}; the lease will expire and it will be retried", job.id(), e);
        }
    }

    // ------------------------------------------------------------------ background

    private void heartbeat() {
        if (inFlight.isEmpty()) return;
        try {
            jdbc.sql("""
                    UPDATE jobs SET locked_until = clock_timestamp() + make_interval(secs => :secs)
                     WHERE locked_by = :worker AND status = 'running'
                    """)
                    .param("secs", props.lease().toMillis() / 1000.0)
                    .param("worker", workerId)
                    .update();
        } catch (RuntimeException e) {
            log.warn("heartbeat failed: {}", e.toString());
        }
    }

    private void reap() {
        try {
            JobRepository.ReapResult r = repo.reapExpiredLeases(500);
            if (r.requeued() + r.deadLettered() > 0) {
                reaperRequeued.increment(r.requeued());
                reaperDead.increment(r.deadLettered());
                log.info("reaper: requeued {} and dead-lettered {} jobs with expired leases", r.requeued(), r.deadLettered());
                wake.signal();
            }
        } catch (RuntimeException e) {
            log.warn("reaper failed: {}", e.toString());
        }
    }

    /** On shutdown, hand unfinished jobs straight back instead of waiting for the lease to expire. */
    private void releaseLeases() {
        try {
            int n = jdbc.sql("""
                    UPDATE jobs
                       SET status = 'queued', attempts = GREATEST(attempts - 1, 0), run_at = clock_timestamp(),
                           locked_by = NULL, locked_until = NULL
                     WHERE locked_by = :worker AND status = 'running'
                    """)
                    .param("worker", workerId)
                    .update();
            if (n > 0) {
                log.info("released {} unfinished jobs back to the queue", n);
                repo.notifyWorkers();
            }
        } catch (RuntimeException e) {
            log.warn("could not release leases on shutdown (the reaper will recover them): {}", e.toString());
        }
    }

    private static Duration min(Duration a, Duration b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    private static void sleepQuietly(Duration d) {
        try {
            Thread.sleep(d);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
