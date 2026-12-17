package dev.jobqueue.worker;

import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/** Wakes an idle worker loop early, for example when Postgres sends NOTIFY job_enqueued. */
@Component
public class WakeSignal {
    private final Semaphore permits = new Semaphore(0);

    public void signal() {
        if (permits.availablePermits() == 0) permits.release();
    }

    /** Waits until signalled or until the timeout passes. Signals sent while busy are merged into one. */
    public void await(Duration timeout) throws InterruptedException {
        if (permits.tryAcquire(timeout.toNanos(), TimeUnit.NANOSECONDS)) {
            permits.drainPermits();
        }
    }
}
