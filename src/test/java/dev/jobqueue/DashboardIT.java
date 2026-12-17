package dev.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import dev.jobqueue.worker.WorkerLoop;
import dev.jobqueue.worker.WorkerPresence;
import dev.jobqueue.worker.WorkerPresenceTestHook;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.web.client.RestClient;

/** The dashboard's state endpoint and the demo-only crash and reset actions. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "queue.worker-enabled=true", "queue.demo-mode=true"})
class DashboardIT extends PostgresTestBase {

    @LocalServerPort int port;
    @Autowired WorkerLoop worker;
    @Autowired WorkerPresence presence;

    private RestClient http() {
        return RestClient.builder().baseUrl("http://localhost:" + port).defaultStatusHandler(s -> true, (q, r) -> {}).build();
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> state() {
        return http().get().uri("/dashboard/state").retrieve().body(Map.class);
    }

    @SuppressWarnings("unchecked")
    private boolean workerListed() {
        return ((List<Map<String, Object>>) state().get("workers")).stream()
                .anyMatch(w -> worker.workerId().equals(w.get("workerId")));
    }

    @Test
    void stateListsThisWorkerAndCountsJobs() throws Exception {
        await("worker presence row", 5_000, this::workerListed);
        http().post().uri("/jobs").header("Content-Type", "application/json").body("{\"type\":\"noop\"}").retrieve().toBodilessEntity();
        await("job counted as succeeded", 5_000, () ->
                ((Map<?, ?>) state().get("counts")).get("succeeded").equals(1));
        assertThat(state().get("demoMode")).isEqualTo(true);
    }

    @Test
    void crashRequestReachesTheWorkerOnItsNextHeartbeat() throws Exception {
        CountDownLatch crashed = new CountDownLatch(1);
        WorkerPresenceTestHook.onCrash(presence, crashed::countDown);
        await("worker presence row", 5_000, this::workerListed);
        Thread.sleep(3_100); // the crash endpoint allows one call every 3 s; don't depend on test order

        var res = http().post().uri("/dashboard/workers/{id}/crash", worker.workerId()).retrieve().toBodilessEntity();
        assertThat(res.getStatusCode().value()).isEqualTo(200);
        assertThat(crashed.await(5, TimeUnit.SECONDS)).isTrue();

        // A second crash within 3 seconds is rate-limited.
        var again = http().post().uri("/dashboard/workers/{id}/crash", worker.workerId()).retrieve().toBodilessEntity();
        assertThat(again.getStatusCode().value()).isEqualTo(429);
        jdbc.sql("UPDATE workers SET kill_requested = false").update();
    }

    @Test
    void crashingAnUnknownWorkerIs404() throws Exception {
        Thread.sleep(3_100); // the crash endpoint allows one call every 3 s; don't depend on test order
        var res = http().post().uri("/dashboard/workers/{id}/crash", "nobody").retrieve().toBodilessEntity();
        assertThat(res.getStatusCode().value()).isEqualTo(404);
    }

    @Test
    void resetDeletesAllJobs() {
        jdbc.sql("INSERT INTO jobs (id, type) SELECT gen_random_uuid(), 'sleep' FROM generate_series(1, 10)").update();
        var res = http().post().uri("/dashboard/reset").retrieve().toBodilessEntity();
        assertThat(res.getStatusCode().value()).isEqualTo(200);
        assertThat(count("SELECT count(*) FROM jobs")).isZero();
    }
}
