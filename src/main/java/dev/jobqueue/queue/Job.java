package dev.jobqueue.queue;

import com.fasterxml.jackson.annotation.JsonRawValue;
import java.time.Instant;
import java.util.UUID;

/** A row of the {@code jobs} table. {@code payload} and {@code errors} hold raw JSON text. */
public record Job(
        UUID id,
        String idempotencyKey,
        String type,
        @JsonRawValue String payload,
        JobStatus status,
        int attempts,
        int maxAttempts,
        Instant runAt,
        String lockedBy,
        Instant lockedUntil,
        String lastError,
        @JsonRawValue String errors,
        Instant createdAt,
        Instant startedAt,
        Instant completedAt) {}
