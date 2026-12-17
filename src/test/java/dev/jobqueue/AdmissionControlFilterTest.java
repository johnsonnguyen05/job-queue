package dev.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import dev.jobqueue.api.AdmissionControlFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class AdmissionControlFilterTest {

    @Test
    void shedsWith503WhenAllSlotsAreBusy() throws Exception {
        var filter = new AdmissionControlFilter(1, Duration.ofMillis(10), new SimpleMeterRegistry());
        CountDownLatch inside = new CountDownLatch(1), release = new CountDownLatch(1);

        Thread holder = Thread.ofVirtual().start(() -> {
            try {
                filter.doFilter(new MockHttpServletRequest("POST", "/jobs"), new MockHttpServletResponse(),
                        (req, res) -> { inside.countDown(); try { release.await(); } catch (InterruptedException ignored) {} });
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        inside.await();

        var rejected = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest("POST", "/jobs"), rejected, new MockFilterChain());
        assertThat(rejected.getStatus()).isEqualTo(503);
        assertThat(rejected.getHeader("Retry-After")).isEqualTo("1");

        var health = new MockHttpServletResponse(); // non-queue endpoints are never shed
        filter.doFilter(new MockHttpServletRequest("GET", "/actuator/health"), health, new MockFilterChain());
        assertThat(health.getStatus()).isEqualTo(200);

        release.countDown();
        holder.join();
        var ok = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest("POST", "/jobs"), ok, new MockFilterChain());
        assertThat(ok.getStatus()).isEqualTo(200);
    }
}
