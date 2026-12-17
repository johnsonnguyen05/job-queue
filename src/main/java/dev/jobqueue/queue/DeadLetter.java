package dev.jobqueue.queue;

import com.fasterxml.jackson.annotation.JsonRawValue;
import java.time.Instant;
import java.util.UUID;

/** A row of the {@code dead_letter_jobs} table. */
public record DeadLetter(
        long id,
        UUID jobId,
        String type,
        @JsonRawValue String payload,
        String idempotencyKey,
        int attempts,
        @JsonRawValue String errors,
        String lastError,
        Instant failedAt,
        Instant replayedAt) {}
