package dev.jobqueue;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.web.client.RestClient;

/** With demo mode off (the default), the destructive dashboard actions are refused. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"queue.worker-enabled=false"})
class DashboardDemoOffIT extends PostgresTestBase {

    @LocalServerPort int port;

    @Test
    void crashAndResetAreForbidden() {
        var http = RestClient.builder().baseUrl("http://localhost:" + port).defaultStatusHandler(s -> true, (q, r) -> {}).build();
        assertThat(http.post().uri("/dashboard/reset").retrieve().toBodilessEntity().getStatusCode().value()).isEqualTo(403);
        assertThat(http.post().uri("/dashboard/workers/x/crash").retrieve().toBodilessEntity().getStatusCode().value()).isEqualTo(403);
        assertThat(http.get().uri("/dashboard/state").retrieve().toBodilessEntity().getStatusCode().value()).isEqualTo(200);
        assertThat(http.get().uri("/").retrieve().toBodilessEntity().getStatusCode().value()).isEqualTo(200);
    }
}
