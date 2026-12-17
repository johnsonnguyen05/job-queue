package dev.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import dev.jobqueue.worker.RetryPolicy;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {
    private static final Duration BASE = Duration.ofMillis(200);
    private static final Duration CAP = Duration.ofSeconds(30);

    @Test
    void ceilingDoublesPerAttemptUpToCap() {
        assertThat(RetryPolicy.ceiling(1, BASE, CAP)).isEqualTo(Duration.ofMillis(200));
        assertThat(RetryPolicy.ceiling(2, BASE, CAP)).isEqualTo(Duration.ofMillis(400));
        assertThat(RetryPolicy.ceiling(5, BASE, CAP)).isEqualTo(Duration.ofMillis(3200));
        assertThat(RetryPolicy.ceiling(20, BASE, CAP)).isEqualTo(CAP);
        assertThat(RetryPolicy.ceiling(1000, BASE, CAP)).isEqualTo(CAP); // no overflow
    }

    @Test
    void delayIsJitteredWithinCeiling() {
        for (int i = 0; i < 1000; i++) {
            Duration d = RetryPolicy.delay(3, BASE, CAP);
            assertThat(d).isBetween(Duration.ZERO, Duration.ofMillis(800));
        }
    }
}
