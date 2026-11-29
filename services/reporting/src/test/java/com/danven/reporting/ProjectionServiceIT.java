package com.danven.reporting;

import static com.danven.reporting.messaging.ReportingFactContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.reporting.messaging.FactMessageReader;
import com.danven.reporting.messaging.InvalidFactException;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;

/** Version-fenced apply on a real database, without Kafka: highest version wins, conflicts commit nothing. */
@SpringBootTest(
        properties = {"messaging.enabled=false", "reporting.projector.enabled=false", "reporting.read-token=test-read-token"})
class ProjectionServiceIT {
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

    ProjectionOutcome checkout(byte[] raw, UUID checkout) {
        return projections.apply(reader.read(CHECKOUT_TOPIC, checkout.toString(), raw), raw);
    }

    ProjectionOutcome payment(byte[] raw, UUID payment) {
        return projections.apply(reader.read(PAYMENT_TOPIC, payment.toString(), raw), raw);
    }

    Map<String, Object> checkoutRow(UUID checkout) {
        return db.queryForMap("SELECT * FROM reporting.checkout_projection WHERE checkout_id=?", checkout);
    }

    Map<String, Object> status(String source) {
        return db.queryForMap("SELECT * FROM reporting.source_status WHERE source=?", source);
    }

    @Test
    void lateOlderVersionAndExactDuplicateNeverReplaceTheHighestVersion() {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        byte[] v1 = TestFacts.checkout(checkout, occurrence, 1, "OPEN"), v2 = TestFacts.checkout(checkout, occurrence, 2, "CONFIRMED");

        assertThat(checkout(v1, checkout)).isEqualTo(ProjectionOutcome.APPLIED);
        assertThat(checkout(v2, checkout)).isEqualTo(ProjectionOutcome.APPLIED);
        var applied = status("booking");
        assertThat(checkout(v1, checkout)).isEqualTo(ProjectionOutcome.STALE);
        assertThat(checkout(v2, checkout)).isEqualTo(ProjectionOutcome.DUPLICATE);

        var row = checkoutRow(checkout);
        assertThat(row.get("version")).isEqualTo(2L);
        assertThat(row.get("resolution")).isEqualTo("CONFIRMED");
        assertThat(row.get("booking_id")).isNotNull();
        var after = status("booking");
        assertThat((long) after.get("stale_count") - (long) applied.get("stale_count")).isEqualTo(1);
        assertThat((long) after.get("duplicate_count") - (long) applied.get("duplicate_count")).isEqualTo(1);
        assertThat(after.get("applied_count")).isEqualTo(applied.get("applied_count"));
        // Ignored copies prove processing, not new data.
        assertThat(after.get("last_applied_at")).isEqualTo(applied.get("last_applied_at"));
        assertThat((Timestamp) after.get("last_processed_at")).isAfter((Timestamp) applied.get("last_processed_at"));
    }

    @Test
    void newerVersionNeverWaitsForAMissingPredecessor() {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        assertThat(checkout(TestFacts.checkout(checkout, occurrence, 1, "OPEN"), checkout))
                .isEqualTo(ProjectionOutcome.APPLIED);
        assertThat(checkout(TestFacts.checkout(checkout, occurrence, 3, "CANCELLED"), checkout))
                .isEqualTo(ProjectionOutcome.APPLIED);
        assertThat(checkoutRow(checkout).get("resolution")).isEqualTo("CANCELLED");

        UUID other = UUID.randomUUID();
        assertThat(checkout(TestFacts.checkout(other, occurrence, 4, "CONFIRMED"), other))
                .isEqualTo(ProjectionOutcome.APPLIED);
        assertThat(checkout(TestFacts.checkout(other, occurrence, 2, "OPEN"), other))
                .isEqualTo(ProjectionOutcome.STALE);
        assertThat(checkoutRow(other).get("version")).isEqualTo(4L);
    }

    @Test
    void differentBytesAtTheStoredVersionAreRejectedAndCommitNothing() {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        byte[] v1 = TestFacts.checkout(checkout, occurrence, 1, "OPEN");
        checkout(v1, checkout);
        var before = status("booking");

        // Same JSON content reformatted is different bytes: still a conflict, since relays resend exact bytes.
        byte[] reformatted = (new String(v1, StandardCharsets.UTF_8) + " ").getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> checkout(reformatted, checkout)).isInstanceOf(InvalidFactException.class);
        byte[] conflicting = TestFacts.checkout(checkout, occurrence, 1, "EXPIRED");
        assertThatThrownBy(() -> checkout(conflicting, checkout))
                .isInstanceOf(InvalidFactException.class)
                .hasMessageContaining("Different content");

        assertThat(checkoutRow(checkout).get("resolution")).isEqualTo("OPEN");
        assertThat(status("booking")).isEqualTo(before);
    }

    @Test
    void newerVersionMayNotChangeImmutableFieldsButOlderOnesAreSimplyStale() {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        checkout(TestFacts.checkout(checkout, occurrence, 2, "OPEN"), checkout);

        assertThatThrownBy(() -> checkout(TestFacts.checkout(checkout, UUID.randomUUID(), 3, "OPEN"), checkout))
                .isInstanceOf(InvalidFactException.class)
                .hasMessageContaining("immutable");
        assertThatThrownBy(() -> checkout(TestFacts.checkout(checkout, occurrence, 3, "OPEN", 999, 2), checkout))
                .isInstanceOf(InvalidFactException.class);
        assertThatThrownBy(() -> checkout(TestFacts.checkout(checkout, occurrence, 3, "OPEN", 12000, 3), checkout))
                .isInstanceOf(InvalidFactException.class);
        assertThat(checkout(TestFacts.checkout(checkout, UUID.randomUUID(), 1, "OPEN"), checkout))
                .isEqualTo(ProjectionOutcome.STALE);
        assertThat(checkoutRow(checkout).get("occurrence_id")).isEqualTo(occurrence);
    }

    @Test
    void paymentFactsUseTheSameFenceAndKeepTheirCheckout() {
        UUID payment = UUID.randomUUID(), checkout = UUID.randomUUID();
        assertThat(payment(TestFacts.payment(payment, checkout, 2, "SUCCEEDED", 5000), payment))
                .isEqualTo(ProjectionOutcome.APPLIED);
        assertThat(payment(TestFacts.payment(payment, checkout, 1, "PENDING", 5000), payment))
                .isEqualTo(ProjectionOutcome.STALE);
        assertThat(payment(TestFacts.payment(payment, checkout, 3, "REFUNDED", 5000), payment))
                .isEqualTo(ProjectionOutcome.APPLIED);
        assertThatThrownBy(() -> payment(TestFacts.payment(payment, UUID.randomUUID(), 4, "REFUNDED", 5000), payment))
                .isInstanceOf(InvalidFactException.class);
        assertThatThrownBy(() -> payment(TestFacts.payment(payment, checkout, 4, "REFUNDED", 6000), payment))
                .isInstanceOf(InvalidFactException.class);

        var row = db.queryForMap("SELECT * FROM reporting.payment_projection WHERE payment_id=?", payment);
        assertThat(row.get("version")).isEqualTo(3L);
        assertThat(row.get("captured_minor")).isEqualTo(5000L);
        assertThat(row.get("refunded_minor")).isEqualTo(5000L);
        assertThat(row.get("checkout_id")).isEqualTo(checkout);
    }

    @Test
    void concurrentAppliesOfOneAggregateEndAtTheHighestVersion() throws Exception {
        try (var pool = Executors.newFixedThreadPool(4)) {
            for (int round = 0; round < 20; round++) {
                UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
                var start = new CountDownLatch(1);
                List<Future<ProjectionOutcome>> results = new ArrayList<>();
                for (long version : new long[] {3, 1, 2, 3}) {
                    byte[] raw = TestFacts.checkout(checkout, occurrence, version, version == 3 ? "CONFIRMED" : "OPEN");
                    results.add(pool.submit(() -> {
                        start.await();
                        return checkout(raw, checkout);
                    }));
                }
                start.countDown();
                var outcomes = new ArrayList<ProjectionOutcome>();
                for (var result : results) {
                    outcomes.add(result.get(30, TimeUnit.SECONDS));
                }
                assertThat(checkoutRow(checkout).get("version")).isEqualTo(3L);
                assertThat(outcomes).contains(ProjectionOutcome.APPLIED);
                assertThat(outcomes.stream().filter(o -> o == ProjectionOutcome.DUPLICATE).count())
                        .isLessThanOrEqualTo(1);
            }
        }
    }
}
