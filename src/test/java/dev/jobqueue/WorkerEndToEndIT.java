package dev.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;

/** Full path: HTTP API → Postgres → background worker → outcome, with a short retry backoff. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "queue.worker-enabled=true",
        "queue.retry-base=10ms",
        "queue.retry-cap=50ms",
        "queue.poll-max=200ms",
        "queue.reaper-interval=200ms"})
class WorkerEndToEndIT extends PostgresTestBase {

    @LocalServerPort
    int port;

    private RestClient http() {
        return RestClient.builder().baseUrl("http://localhost:" + port)
                .defaultStatusHandler(s -> true, (req, res) -> {}) // tests check status codes themselves
                .build();
    }

    @SuppressWarnings("unchecked")
    private ResponseEntity<Map<String, Object>> post(String key, String body) {
        var req = http().post().uri("/jobs").header("Content-Type", "application/json");
        if (key != null) req = req.header("Idempotency-Key", key);
        return (ResponseEntity<Map<String, Object>>) (ResponseEntity<?>) req.body(body).retrieve().toEntity(Map.class);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> job(Object id) {
        return http().get().uri("/jobs/{id}", id).retrieve().body(Map.class);
    }

    @Test
    void flakyJobIsRetriedUntilItSucceeds() throws Exception {
        var res = post(null, "{\"type\":\"flaky\",\"payload\":{\"failTimes\":2},\"maxAttempts\":5}");
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        Object id = res.getBody().get("id");

        await("flaky job succeeds", 10_000, () -> "succeeded".equals(job(id).get("status")));
        assertThat(job(id).get("attempts")).isEqualTo(3);
        assertThat(count("SELECT count(*) FROM job_effects")).isEqualTo(1);
    }

    @Test
    void poisonJobLandsInDlqAndCanBeReplayed() throws Exception {
        Object id = post(null, "{\"type\":\"poison\",\"maxAttempts\":3}").getBody().get("id");
        await("poison job dead-lettered", 10_000, () -> "dead".equals(job(id).get("status")));
        assertThat(job(id).get("attempts")).isEqualTo(3);

        var dlq = http().get().uri("/dlq").retrieve().body(java.util.List.class);
        assertThat(dlq).hasSize(1);
        Object dlqId = ((Map<?, ?>) dlq.getFirst()).get("id");

        var replay = http().post().uri("/dlq/{id}/replay", dlqId).retrieve().toBodilessEntity();
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
        await("replayed poison job dead again", 10_000, () -> count("SELECT count(*) FROM dead_letter_jobs") == 2);
    }

    @Test
    void unknownJobTypeIsDeadLetteredWithoutRetrying() throws Exception {
        Object id = post(null, "{\"type\":\"does-not-exist\",\"maxAttempts\":5}").getBody().get("id");
        await("unknown type dead-lettered", 10_000, () -> "dead".equals(job(id).get("status")));
        assertThat(job(id).get("attempts")).isEqualTo(1);
    }

    @Test
    void idempotencyKeyDeduplicatesOverHttp() throws Exception {
        String key = UUID.randomUUID().toString();
        var first = post(key, "{\"type\":\"noop\"}");
        var second = post(key, "{\"type\":\"noop\"}");
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getHeaders().getFirst("Idempotent-Replayed")).isEqualTo("true");
        assertThat(second.getBody().get("id")).isEqualTo(first.getBody().get("id"));

        var conflicting = post(key, "{\"type\":\"sleep\"}");
        assertThat(conflicting.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT);

        await("noop processed", 10_000, () -> count("SELECT count(*) FROM job_effects") == 1);
        assertThat(count("SELECT count(*) FROM jobs")).isEqualTo(1);
    }

    @Test
    void invalidRequestIsRejected() {
        assertThat(post(null, "{\"type\":\"\"}").getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(post(null, "{\"type\":\"noop\",\"maxAttempts\":0}").getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void manyJobsDrainThroughTheWorker() throws Exception {
        for (int i = 0; i < 500; i++) post(null, "{\"type\":\"sleep\",\"payload\":{\"ms\":5}}");
        await("500 jobs succeeded", 20_000, () -> count("SELECT count(*) FROM jobs WHERE status='succeeded'") == 500);
        assertThat(count("SELECT sum(duplicates) FROM job_effects")).isZero();
    }
}
