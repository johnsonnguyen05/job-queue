package dev.jobqueue.worker.handlers;

import dev.jobqueue.queue.Job;
import dev.jobqueue.worker.JobHandler;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.JsonNode;

/**
 * Demo job types used by the tests and the load tests.
 *
 * <ul>
 *   <li>{@code noop}: does nothing, so it measures pure queue overhead.</li>
 *   <li>{@code sleep {"ms": 20}}: simulates I/O-bound work.</li>
 *   <li>{@code flaky {"failRate": 0.3}} or {@code {"failTimes": 2}}: fails at random,
 *       or fails the first N attempts and then succeeds.</li>
 *   <li>{@code poison}: always fails, so it ends up in the DLQ after max_attempts.</li>
 * </ul>
 */
@Configuration
public class DemoHandlers {

    @Bean
    JobHandler noopHandler() {
        return simple("noop", (job, p) -> {});
    }

    @Bean
    JobHandler sleepHandler() {
        return simple("sleep", (job, p) -> Thread.sleep(Math.max(0, p.path("ms").asInt(10))));
    }

    @Bean
    JobHandler flakyHandler() {
        return simple("flaky", (job, p) -> {
            int failTimes = p.path("failTimes").asInt(-1);
            if (failTimes >= 0) {
                if (job.attempts() <= failTimes) {
                    throw new IllegalStateException("flaky: planned failure on attempt " + job.attempts());
                }
                return;
            }
            double failRate = p.path("failRate").asDouble(0.5);
            if (ThreadLocalRandom.current().nextDouble() < failRate) {
                throw new IllegalStateException("flaky: random failure on attempt " + job.attempts());
            }
        });
    }

    @Bean
    JobHandler poisonHandler() {
        return simple("poison", (job, p) -> {
            throw new IllegalStateException("poison: this job always fails");
        });
    }

    @FunctionalInterface
    interface Body {
        void run(Job job, JsonNode payload) throws Exception;
    }

    private static JobHandler simple(String type, Body body) {
        return new JobHandler() {
            @Override
            public String type() {
                return type;
            }

            @Override
            public void handle(Job job, JsonNode payload) throws Exception {
                body.run(job, payload);
            }
        };
    }
}
