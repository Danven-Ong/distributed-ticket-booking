package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

import java.net.URI;
import java.net.http.*;

/**
 * As Compose runs it: health and Prometheus metrics on a separate management port, which Compose never publishes;
 * nothing but health on the customer port.
 */
@ActiveProfiles("demo")
@org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MetricsEndpointIT {
    /** A fixed free port: with both ports "0", Boot would treat them as the same port. */
    @org.springframework.test.context.DynamicPropertySource
    static void managementPort(org.springframework.test.context.DynamicPropertyRegistry registry) throws Exception {
        try (var socket = new java.net.ServerSocket(0)) {
            int free = socket.getLocalPort();
            registry.add("management.server.port", () -> free);
        }
    }

    @LocalServerPort int port;
    @LocalManagementPort int managementPort;

    @Test
    void metricsAreOnTheManagementPortOnly() throws Exception {
        assertThat(managementPort).isNotEqualTo(port);
        get(port, "/api/v1/events"); // one request, so the HTTP timer exists

        var metrics = get(managementPort, "/actuator/prometheus");
        assertThat(metrics.statusCode()).as("Prometheus scrapes without a session: %s", metrics.body()).isEqualTo(200);
        assertThat(metrics.body())
                .contains("http_server_requests_seconds_count")
                .contains("hikaricp_connections_active")
                .contains("jvm_memory_used_bytes")
                .as("no business IDs in metric labels")
                .doesNotContainPattern("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
        assertThat(get(managementPort, "/actuator/health/readiness").statusCode()).isEqualTo(200);

        assertThat(get(port, "/actuator/prometheus").statusCode())
                .as("not served on the customer port")
                .isIn(401, 404);
    }

    static HttpResponse<String> get(int port, String path) throws Exception {
        return HttpClient.newHttpClient()
                .send(
                        HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
                        HttpResponse.BodyHandlers.ofString());
    }
}
