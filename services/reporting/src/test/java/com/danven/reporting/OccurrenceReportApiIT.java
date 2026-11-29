package com.danven.reporting;

import static com.danven.reporting.messaging.ReportingFactContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.reporting.messaging.FactMessageReader;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;

/**
 * The report API over a real database, with facts applied directly (no Kafka) and freshness rows set explicitly, so
 * attribution, cash flow, 404 freshness and authentication are checked deterministically.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "messaging.enabled=false",
            "reporting.projector.enabled=false",
            "reporting.read-token=test-read-token"
        })
@TestMethodOrder(MethodOrderer.MethodName.class)
class OccurrenceReportApiIT {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");

    static {
        postgres.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired ProjectionService projections;
    @Autowired FactMessageReader reader;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;
    @LocalServerPort int port;

    void checkout(UUID checkout, UUID occurrence, long version, String resolution, long amount, int seats) {
        byte[] raw = TestFacts.checkout(checkout, occurrence, version, resolution, amount, seats);
        projections.apply(reader.read(CHECKOUT_TOPIC, checkout.toString(), raw), raw);
    }

    void payment(UUID payment, UUID checkout, long version, String status, long amount) {
        byte[] raw = TestFacts.payment(payment, checkout, version, status, amount);
        projections.apply(reader.read(PAYMENT_TOPIC, payment.toString(), raw), raw);
    }

    HttpResponse<String> get(String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path));
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    JsonNode report(String path) throws Exception {
        var response = get(path, "test-read-token");
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return json.readTree(response.body());
    }

    void sources(String sql) {
        db.update("UPDATE reporting.source_status SET " + sql);
    }

    @Test
    void a_freshDatabaseReportsRebuildingWithNoLagSample() throws Exception {
        var freshness = report("/api/v1/reports/occurrences").get("freshness");
        assertThat(freshness.get("status").stringValue()).isEqualTo("REBUILDING");
        assertThat(freshness.get("booking").get("lagRecords").isNull()).isTrue();
        assertThat(freshness.get("payment").get("lagSeconds").isNull()).isTrue();
    }

    @Test
    void b_reportsRequireTheReadTokenButHealthStaysOpen() throws Exception {
        assertThat(get("/api/v1/reports/occurrences", null).statusCode()).isEqualTo(401);
        assertThat(get("/api/v1/reports/occurrences", "wrong-token").statusCode()).isEqualTo(401);
        assertThat(get("/actuator/health/readiness", null).statusCode()).isEqualTo(200);
        var ok = get("/api/v1/reports/occurrences", "test-read-token");
        assertThat(ok.headers().firstValue("Cache-Control")).hasValue("no-store");
    }

    @Test
    void c_bookingsComeFromCheckoutsAndCashFromEveryPaymentAttempt() throws Exception {
        UUID occurrence = UUID.randomUUID();
        UUID confirmed = UUID.randomUUID(), cancelled = UUID.randomUUID(), unbooked = UUID.randomUUID();
        checkout(confirmed, occurrence, 2, "CONFIRMED", 12000, 2);
        payment(UUID.randomUUID(), confirmed, 2, "SUCCEEDED", 12000);
        // Declined first attempt, then a successful one refunded on cancellation: two attempts, one booking.
        checkout(cancelled, occurrence, 3, "CANCELLED", 8000, 1);
        payment(UUID.randomUUID(), cancelled, 2, "DECLINED", 8000);
        payment(UUID.randomUUID(), cancelled, 4, "REFUNDED", 8000);
        // Paid, but finalization failed: captured cash, no booking.
        checkout(unbooked, occurrence, 2, "REFUND_REQUIRED", 5000, 1);
        payment(UUID.randomUUID(), unbooked, 2, "SUCCEEDED", 5000);
        checkout(UUID.randomUUID(), occurrence, 1, "OPEN", 4000, 1);
        checkout(UUID.randomUUID(), occurrence, 2, "EXPIRED", 4000, 1);

        var totals = report("/api/v1/reports/occurrences/" + occurrence).get("occurrence");
        assertThat(totals.get("confirmedBookings").longValue()).isEqualTo(1);
        assertThat(totals.get("confirmedSeats").longValue()).isEqualTo(2);
        assertThat(totals.get("cancelledBookings").longValue()).isEqualTo(1);
        assertThat(totals.get("refundRequiredCheckouts").longValue()).isEqualTo(1);
        assertThat(totals.get("openCheckouts").longValue()).isEqualTo(1);
        assertThat(totals.get("expiredCheckouts").longValue()).isEqualTo(1);
        assertThat(totals.get("capturedMinor").longValue()).isEqualTo(25000);
        assertThat(totals.get("refundedMinor").longValue()).isEqualTo(8000);
        assertThat(totals.get("netCashFlowMinor").longValue()).isEqualTo(17000);
        assertThat(totals.get("currency").stringValue()).isEqualTo("SGD");
    }

    @Test
    void d_paymentBeforeItsCheckoutIsUnattributedUntilTheCheckoutArrives() throws Exception {
        UUID occurrence = UUID.randomUUID(), checkout = UUID.randomUUID();
        long before = report("/api/v1/reports/occurrences").get("unattributed").get("capturedMinor").longValue();
        payment(UUID.randomUUID(), checkout, 2, "SUCCEEDED", 3000);

        var early = report("/api/v1/reports/occurrences");
        assertThat(early.get("unattributed").get("capturedMinor").longValue()).isEqualTo(before + 3000);
        assertThat(get("/api/v1/reports/occurrences/" + occurrence, "test-read-token").statusCode()).isEqualTo(404);

        checkout(checkout, occurrence, 2, "CONFIRMED", 3000, 1);
        var attributed = report("/api/v1/reports/occurrences");
        assertThat(attributed.get("unattributed").get("capturedMinor").longValue()).isEqualTo(before);
        var totals = report("/api/v1/reports/occurrences/" + occurrence).get("occurrence");
        assertThat(totals.get("capturedMinor").longValue()).isEqualTo(3000);
        assertThat(totals.get("confirmedBookings").longValue()).isEqualTo(1);
        boolean listed = false;
        for (var row : attributed.get("occurrences")) {
            listed |= row.get("occurrenceId").stringValue().equals(occurrence.toString());
        }
        assertThat(listed).isTrue();
    }

    @Test
    void e_unprojectedOccurrenceIs404WithFreshnessNotAClaimOfAbsence() throws Exception {
        sources("rebuild_started_at=clock_timestamp()");
        var response = get("/api/v1/reports/occurrences/" + UUID.randomUUID(), "test-read-token");
        assertThat(response.statusCode()).isEqualTo(404);
        var problem = json.readTree(response.body());
        assertThat(problem.get("title").stringValue()).isEqualTo("No projected checkout for this occurrence");
        assertThat(problem.get("freshness").get("status").stringValue()).isEqualTo("REBUILDING");
        assertThat(problem.get("diagnostics").has("quarantinedCount")).isTrue();
        assertThat(get("/api/v1/reports/occurrences/not-a-uuid", "test-read-token").statusCode()).isEqualTo(400);
    }

    @Test
    void f_freshnessFollowsTheStoredLagSamples() throws Exception {
        sources("rebuild_started_at=NULL,lag_records=0,lag_sampled_at=clock_timestamp(),caught_up_at=clock_timestamp()");
        var fresh = report("/api/v1/reports/occurrences").get("freshness");
        assertThat(fresh.get("status").stringValue()).isEqualTo("FRESH");
        assertThat(fresh.get("booking").get("lagSeconds").longValue()).isZero();

        sources("lag_sampled_at=clock_timestamp()-interval '60 seconds'");
        assertThat(report("/api/v1/reports/occurrences").get("freshness").get("status").stringValue())
                .isEqualTo("STALE");

        sources("lag_records=5,lag_sampled_at=clock_timestamp(),caught_up_at=clock_timestamp()-interval '60 seconds'");
        var behind = report("/api/v1/reports/occurrences").get("freshness");
        assertThat(behind.get("status").stringValue()).isEqualTo("STALE");
        assertThat(behind.get("payment").get("lagRecords").longValue()).isEqualTo(5);
        assertThat(behind.get("payment").get("lagSeconds").longValue()).isBetween(59L, 70L);
    }

    @Test
    void g_ignoredCopiesMoveLastProcessedButNotLastApplied() throws Exception {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        checkout(checkout, occurrence, 2, "CONFIRMED", 1000, 1);
        var applied = report("/api/v1/reports/occurrences").get("freshness").get("booking");
        Thread.sleep(20);
        checkout(checkout, occurrence, 2, "CONFIRMED", 1000, 1);
        checkout(checkout, occurrence, 1, "OPEN", 1000, 1);
        var ignored = report("/api/v1/reports/occurrences").get("freshness").get("booking");
        assertThat(ignored.get("lastAppliedAt").stringValue()).isEqualTo(applied.get("lastAppliedAt").stringValue());
        assertThat(ignored.get("lastProcessedAt").stringValue()).isNotEqualTo(applied.get("lastProcessedAt").stringValue());
    }
}
