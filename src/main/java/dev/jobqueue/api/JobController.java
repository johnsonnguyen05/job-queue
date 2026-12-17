package dev.jobqueue.api;

import dev.jobqueue.config.QueueProperties;
import dev.jobqueue.queue.DeadLetter;
import dev.jobqueue.queue.Job;
import dev.jobqueue.queue.JobRepository;
import dev.jobqueue.queue.JobRepository.EnqueueResult;
import dev.jobqueue.queue.JobRepository.NewJob;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;

@RestController
@Validated
@ConditionalOnProperty(name = "queue.api-enabled", havingValue = "true", matchIfMissing = true)
public class JobController {

    public record EnqueueRequest(
            @NotBlank @Size(max = 100) @Pattern(regexp = "[a-zA-Z0-9_.:-]+") String type,
            JsonNode payload,
            @Min(1) @Max(100) Integer maxAttempts,
            Instant runAt) {}

    private final JobRepository repo;
    private final QueueProperties props;
    private final Counter created;
    private final Counter deduplicated;

    public JobController(JobRepository repo, QueueProperties props, MeterRegistry meters) {
        this.repo = repo;
        this.props = props;
        this.created = Counter.builder("jobqueue.enqueued").tag("result", "created").register(meters);
        this.deduplicated = Counter.builder("jobqueue.enqueued").tag("result", "deduplicated").register(meters);
    }

    /**
     * Enqueue a job. With an {@code Idempotency-Key} header, retrying the same request is safe:
     * the first call returns 201 Created and later calls return 200 OK with the same job.
     */
    @PostMapping("/jobs")
    public ResponseEntity<Job> enqueue(
            @RequestHeader(value = "Idempotency-Key", required = false) @Size(max = 200) String idempotencyKey,
            @Valid @RequestBody EnqueueRequest req) {
        String payload = (req.payload() == null || req.payload().isNull()) ? "{}" : req.payload().toString();
        int maxAttempts = req.maxAttempts() == null ? 5 : req.maxAttempts();
        String key = (idempotencyKey == null || idempotencyKey.isBlank()) ? null : idempotencyKey;

        EnqueueResult r = repo.enqueue(new NewJob(req.type(), payload, maxAttempts, key, req.runAt()), props.notifyOnEnqueue());
        if (r.created()) {
            created.increment();
            return ResponseEntity.created(URI.create("/jobs/" + r.job().id())).body(r.job());
        }
        deduplicated.increment();
        if (!r.job().type().equals(req.type())) {
            // Same key reused for a different job: a client bug, so tell them.
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "Idempotency-Key already used for a job of type '" + r.job().type() + "'");
        }
        return ResponseEntity.ok().header("Idempotent-Replayed", "true").body(r.job());
    }

    @GetMapping("/jobs/{id}")
    public Job get(@PathVariable UUID id) {
        return repo.find(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return repo.countsByStatus();
    }

    @GetMapping("/dlq")
    public List<DeadLetter> deadLetters(@RequestParam(defaultValue = "50") @Min(1) @Max(1000) int limit,
                                        @RequestParam(defaultValue = "false") boolean includeReplayed) {
        return repo.listDeadLetters(limit, includeReplayed);
    }

    public record ReplayRequest(@Min(1) @Max(100) Integer maxAttempts) {}

    @PostMapping("/dlq/{id}/replay")
    public Job replay(@PathVariable long id, @Valid @RequestBody(required = false) ReplayRequest body) {
        Integer maxAttempts = body == null ? null : body.maxAttempts();
        return repo.replay(id, maxAttempts).orElseThrow(() ->
                new ResponseStatusException(HttpStatus.CONFLICT, "dead letter " + id + " not found or already replayed"));
    }
}
