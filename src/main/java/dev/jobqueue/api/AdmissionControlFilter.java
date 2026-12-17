package dev.jobqueue.api;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Load shedding for the API. With virtual threads Tomcat accepts every connection, so under
 * overload requests would pile up waiting for a database connection until the heap runs
 * out. This filter caps how many {@code /jobs} and {@code /dlq} requests are in flight. A
 * request that cannot get a slot within {@code api.admission-wait} gets an immediate
 * 503 with {@code Retry-After}, so clients back off and the server keeps serving at capacity.
 */
@Component
@ConditionalOnProperty(name = "queue.api-enabled", havingValue = "true", matchIfMissing = true)
public class AdmissionControlFilter extends OncePerRequestFilter {

    private final Semaphore permits;
    private final long waitMillis;
    private final Counter shed;

    public AdmissionControlFilter(@Value("${api.max-inflight:256}") int maxInflight,
                                  @Value("${api.admission-wait:50ms}") java.time.Duration wait,
                                  MeterRegistry meters) {
        this.permits = new Semaphore(maxInflight);
        this.waitMillis = wait.toMillis();
        this.shed = Counter.builder("jobqueue.api.shed").description("requests rejected with 503 by admission control").register(meters);
        meters.gauge("jobqueue.api.inflight", permits, p -> maxInflight - p.availablePermits());
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String uri = request.getRequestURI();
        return !(uri.startsWith("/jobs") || uri.startsWith("/dlq"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        boolean acquired;
        try {
            acquired = permits.tryAcquire(waitMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            acquired = false;
        }
        if (!acquired) {
            shed.increment();
            res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            res.setHeader("Retry-After", "1");
            res.setContentType("application/json");
            res.getWriter().write("{\"error\":\"overloaded, retry later\"}");
            return;
        }
        try {
            chain.doFilter(req, res);
        } finally {
            permits.release();
        }
    }
}
