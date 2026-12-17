package dev.jobqueue.worker;

import dev.jobqueue.queue.Job;
import tools.jackson.databind.JsonNode;

/**
 * Executes one job type. Delivery is at-least-once: a handler may run more than once for the
 * same job (for example after a worker crash), so its external side effects must be
 * idempotent. Use {@link Job#id()} as the dedupe key.
 *
 * <p>Throw {@link NonRetryableException} for failures that retrying cannot fix (bad input).
 * Any other exception is retried with backoff until {@code max_attempts} is used up.
 */
public interface JobHandler {
    String type();

    void handle(Job job, JsonNode payload) throws Exception;
}
