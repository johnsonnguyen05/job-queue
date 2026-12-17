package dev.jobqueue.config;

import java.net.InetAddress;
import java.time.Duration;
import java.util.UUID;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Queue tuning. Every value can be set through an environment variable (see application.yml).
 *
 * @param apiEnabled      serve the HTTP API from this process
 * @param workerEnabled   run the worker loop and lease reaper in this process
 * @param workerId        lease owner id; defaults to hostname + random suffix
 * @param concurrency     jobs executed at once by this worker (virtual threads)
 * @param maxClaimBatch   upper bound on rows claimed per claim query
 * @param lease           how long a claim is valid before the reaper may take it back
 * @param pollMin         idle poll interval right after work was found
 * @param pollMax         idle poll interval ceiling (exponential backoff while idle)
 * @param retryBase       base for exponential retry backoff
 * @param retryCap        ceiling for a single retry delay
 * @param reaperInterval  how often to look for expired leases
 * @param notifyOnEnqueue send NOTIFY on enqueue so idle workers wake immediately
 * @param shutdownGrace   how long to wait for in-flight jobs on shutdown
 * @param demoMode        enable dashboard actions that are unsafe in production (kill a worker, reset tables)
 */
@ConfigurationProperties("queue")
public record QueueProperties(
        boolean apiEnabled,
        boolean workerEnabled,
        String workerId,
        int concurrency,
        int maxClaimBatch,
        Duration lease,
        Duration pollMin,
        Duration pollMax,
        Duration retryBase,
        Duration retryCap,
        Duration reaperInterval,
        boolean notifyOnEnqueue,
        Duration shutdownGrace,
        boolean demoMode) {

    public QueueProperties {
        if (workerId == null || workerId.isBlank()) {
            workerId = hostname() + "-" + UUID.randomUUID().toString().substring(0, 8);
        }
        if (concurrency <= 0) concurrency = 32;
        if (maxClaimBatch <= 0) maxClaimBatch = concurrency;
        if (lease == null) lease = Duration.ofSeconds(30);
        if (pollMin == null) pollMin = Duration.ofMillis(10);
        if (pollMax == null) pollMax = Duration.ofSeconds(1);
        if (retryBase == null) retryBase = Duration.ofMillis(200);
        if (retryCap == null) retryCap = Duration.ofSeconds(30);
        if (reaperInterval == null) reaperInterval = Duration.ofSeconds(5);
        if (shutdownGrace == null) shutdownGrace = Duration.ofSeconds(20);
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "worker";
        }
    }
}
