package dev.jobqueue.worker;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Exponential backoff with "full jitter": delay = random(0, min(cap, base * 2^(attempt-1))).
 * The jitter spreads retries out so that a burst of failures does not come back as a burst.
 */
public final class RetryPolicy {
    private RetryPolicy() {}

    public static Duration ceiling(int attempt, Duration base, Duration cap) {
        int exp = Math.min(Math.max(attempt - 1, 0), 30);
        long ms = base.toMillis() << exp;
        if (ms <= 0 || ms > cap.toMillis()) ms = cap.toMillis();
        return Duration.ofMillis(ms);
    }

    public static Duration delay(int attempt, Duration base, Duration cap) {
        long ceil = ceiling(attempt, base, cap).toMillis();
        return Duration.ofMillis(ThreadLocalRandom.current().nextLong(ceil + 1));
    }
}
