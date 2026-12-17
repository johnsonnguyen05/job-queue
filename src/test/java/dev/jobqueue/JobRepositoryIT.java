package dev.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import dev.jobqueue.queue.Job;
import dev.jobqueue.queue.JobRepository;
import dev.jobqueue.queue.JobRepository.EnqueueResult;
import dev.jobqueue.queue.JobRepository.FailOutcome;
import dev.jobqueue.queue.JobRepository.NewJob;
import dev.jobqueue.queue.JobStatus;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/** Queue semantics checked against the repository directly, with the background worker turned off. */
@SpringBootTest(properties = {"queue.worker-enabled=false", "spring.datasource.hikari.maximum-pool-size=60"})
class JobRepositoryIT extends PostgresTestBase {

    private static final Duration LEASE = Duration.ofSeconds(30);

    @Autowired
    JobRepository repo;

    private Job enqueue(String type, String payload, int maxAttempts) {
        return repo.enqueue(new NewJob(type, payload, maxAttempts, null, null), false).job();
    }

    @Test
    void concurrentWorkersProcessEveryJobExactlyOnce() throws Exception {
        int jobs = 10_000, workers = 8;
        jdbc.sql("""
                INSERT INTO jobs (id, type, payload)
                SELECT gen_random_uuid(), 'noop', '{}'::jsonb FROM generate_series(1, :n)
                """).param("n", jobs).update();

        Set<UUID> claimed = ConcurrentHashMap.newKeySet();
        AtomicInteger doubleClaims = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        for (int w = 0; w < workers; w++) {
            String id = "w" + w;
            futures.add(pool.submit(() -> {
                start.await();
                while (true) {
                    List<Job> batch = repo.claim(id, 25, LEASE);
                    if (batch.isEmpty()) return null;
                    for (Job j : batch) {
                        if (!claimed.add(j.id())) doubleClaims.incrementAndGet();
                        assertThat(repo.complete(j, id)).isPresent();
                    }
                }
            }));
        }
        start.countDown();
        for (Future<?> f : futures) f.get();
        pool.shutdown();

        assertThat(doubleClaims.get()).isZero();
        assertThat(claimed).hasSize(jobs);
        assertThat(count("SELECT count(*) FROM jobs WHERE status = 'succeeded'")).isEqualTo(jobs);
        assertThat(count("SELECT count(*) FROM job_effects")).isEqualTo(jobs);
        assertThat(count("SELECT coalesce(sum(duplicates), 0) FROM job_effects")).isZero();
        // Work spread across the workers instead of being serialised on one.
        assertThat(count("SELECT count(DISTINCT worker_id) FROM job_effects")).isEqualTo(workers);
    }

    @Test
    void failedAttemptIsRescheduledWithBackoffAndHistory() {
        Job job = enqueue("flaky", "{}", 3);
        Job claimed = repo.claim("w1", 1, LEASE).getFirst();
        assertThat(claimed.attempts()).isEqualTo(1);

        FailOutcome outcome = repo.fail(claimed, "w1", "boom", true, Duration.ofSeconds(60));
        assertThat(outcome).isEqualTo(FailOutcome.RETRY_SCHEDULED);

        Job after = repo.find(job.id()).orElseThrow();
        assertThat(after.status()).isEqualTo(JobStatus.queued);
        assertThat(after.runAt()).isAfter(claimed.runAt().plusSeconds(55));
        assertThat(after.lastError()).isEqualTo("boom");
        assertThat(after.errors()).contains("\"attempt\": 1").contains("boom");
        // Not claimable until run_at passes.
        assertThat(repo.claim("w2", 10, LEASE)).isEmpty();
    }

    @Test
    void exhaustedRetriesMoveJobToDeadLetterQueue() {
        Job job = enqueue("poison", "{\"x\":1}", 2);
        for (int attempt = 1; attempt <= 2; attempt++) {
            Job c = repo.claim("w1", 1, LEASE).getFirst();
            FailOutcome o = repo.fail(c, "w1", "fail #" + attempt, true, Duration.ZERO);
            assertThat(o).isEqualTo(attempt < 2 ? FailOutcome.RETRY_SCHEDULED : FailOutcome.DEAD_LETTERED);
        }
        assertThat(repo.find(job.id()).orElseThrow().status()).isEqualTo(JobStatus.dead);
        var dlq = repo.listDeadLetters(10, false);
        assertThat(dlq).hasSize(1);
        assertThat(dlq.getFirst().jobId()).isEqualTo(job.id());
        assertThat(dlq.getFirst().attempts()).isEqualTo(2);
        assertThat(dlq.getFirst().payload()).contains("\"x\": 1");
        assertThat(dlq.getFirst().errors()).contains("fail #1").contains("fail #2");
    }

    @Test
    void nonRetryableFailureSkipsRemainingAttempts() {
        enqueue("noop", "{}", 10);
        Job c = repo.claim("w1", 1, LEASE).getFirst();
        assertThat(repo.fail(c, "w1", "bad input", false, Duration.ZERO)).isEqualTo(FailOutcome.DEAD_LETTERED);
        assertThat(count("SELECT count(*) FROM dead_letter_jobs")).isEqualTo(1);
    }

    @Test
    void expiredLeaseIsReclaimedAndStaleWorkerIsFencedOut() throws Exception {
        Job job = enqueue("noop", "{}", 5);
        Job staleCopy = repo.claim("crashed-worker", 1, Duration.ofMillis(100)).getFirst();
        Thread.sleep(250);

        var reaped = repo.reapExpiredLeases(100);
        assertThat(reaped.requeued()).isEqualTo(1);

        Job fresh = repo.claim("healthy-worker", 1, LEASE).getFirst();
        assertThat(fresh.id()).isEqualTo(job.id());
        assertThat(fresh.attempts()).isEqualTo(2);

        // The "crashed" worker wakes up and tries to report: rejected by the fence.
        assertThat(repo.complete(staleCopy, "crashed-worker")).isEmpty();
        assertThat(repo.fail(staleCopy, "crashed-worker", "late", true, Duration.ZERO)).isEqualTo(FailOutcome.LEASE_LOST);
        // The current owner succeeds, and the effect is recorded exactly once.
        assertThat(repo.complete(fresh, "healthy-worker")).isPresent();
        assertThat(count("SELECT count(*) FROM job_effects")).isEqualTo(1);
        assertThat(count("SELECT sum(duplicates) FROM job_effects")).isZero();
        assertThat(repo.find(job.id()).orElseThrow().errors()).contains("lease expired");
    }

    @Test
    void expiredLeaseOnFinalAttemptIsDeadLettered() throws Exception {
        enqueue("noop", "{}", 1);
        repo.claim("crashed-worker", 1, Duration.ofMillis(50));
        Thread.sleep(150);
        var reaped = repo.reapExpiredLeases(100);
        assertThat(reaped.deadLettered()).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM dead_letter_jobs")).isEqualTo(1);
    }

    @Test
    void concurrentEnqueuesWithSameIdempotencyKeyCreateOneJob() throws Exception {
        int callers = 50;
        ExecutorService pool = Executors.newFixedThreadPool(callers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<EnqueueResult>> results = new ArrayList<>();
        for (int i = 0; i < callers; i++) {
            results.add(pool.submit(() -> {
                start.await();
                return repo.enqueue(new NewJob("noop", "{}", 5, "order-42", null), false);
            }));
        }
        start.countDown();
        Set<UUID> ids = ConcurrentHashMap.newKeySet();
        int created = 0;
        for (Future<EnqueueResult> f : results) {
            EnqueueResult r = f.get();
            ids.add(r.job().id());
            if (r.created()) created++;
        }
        pool.shutdown();
        assertThat(created).isEqualTo(1);
        assertThat(ids).hasSize(1);
        assertThat(count("SELECT count(*) FROM jobs")).isEqualTo(1);
    }

    @Test
    void replayPutsDeadJobBackOnQueueOnce() {
        Job job = enqueue("poison", "{}", 1);
        Job c = repo.claim("w1", 1, LEASE).getFirst();
        repo.fail(c, "w1", "boom", true, Duration.ZERO);
        long dlqId = repo.listDeadLetters(1, false).getFirst().id();

        Job replayed = repo.replay(dlqId, 3).orElseThrow();
        assertThat(replayed.id()).isEqualTo(job.id());
        assertThat(replayed.status()).isEqualTo(JobStatus.queued);
        assertThat(replayed.attempts()).isZero();
        assertThat(replayed.maxAttempts()).isEqualTo(3);
        assertThat(repo.replay(dlqId, null)).isEmpty(); // second replay is refused
        assertThat(repo.listDeadLetters(10, false)).isEmpty();

        Job again = repo.claim("w2", 1, LEASE).getFirst();
        assertThat(repo.complete(again, "w2")).isPresent();
    }
}
