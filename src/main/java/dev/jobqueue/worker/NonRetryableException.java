package dev.jobqueue.worker;

/** A failure that retrying cannot fix. The job goes straight to the dead-letter queue. */
public class NonRetryableException extends RuntimeException {
    public NonRetryableException(String message) {
        super(message);
    }
}
