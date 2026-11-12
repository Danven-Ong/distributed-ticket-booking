package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApplicationIT {
    @Autowired JdbcTemplate jdbc;
    @LocalServerPort int port;

    @Test
    void appliesMigrationsAndReportsDatabaseReadiness() throws Exception {
        assertThat(jdbc.queryForObject("SELECT count(*) FROM auth.account", Integer.class)).isZero();
        assertThat(
                        jdbc.queryForObject(
                                "SELECT count(*) FROM flyway_schema_history WHERE success = true AND version = '3'",
                                Integer.class))
                .isEqualTo(1);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT count(*) FROM flyway_schema_history WHERE success = true AND version = '1'",
                                Integer.class))
                .isEqualTo(1);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT count(*) FROM flyway_schema_history WHERE success = true AND version = '2'",
                                Integer.class))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM catalog.event_occurrence", Integer.class))
                .isZero(); // Default profile must not load synthetic demo data.
        assertThat(
                        jdbc.queryForList(
                                "SELECT schema_name FROM information_schema.schemata WHERE schema_name IN "
                                        + "('catalog', 'booking', 'payment', 'notification')",
                                String.class))
                .containsExactlyInAnyOrder("catalog", "booking", "payment", "notification");
        try (var client = HttpClient.newHttpClient()) {
            var response =
                    client.send(
                            HttpRequest.newBuilder(
                                            URI.create("http://localhost:" + port + "/actuator/health/readiness"))
                                    .GET()
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("\"status\":\"UP\"");
            assertThat(response.headers().firstValue("X-Request-ID")).isPresent();
            var csrf =
                    client.send(
                            HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/auth/csrf"))
                                    .GET()
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertThat(csrf.statusCode()).isEqualTo(200);
            assertThat(csrf.headers().allValues("Set-Cookie").toString())
                    .contains("Secure", "HttpOnly", "SameSite=Lax");
        }
    }
}
