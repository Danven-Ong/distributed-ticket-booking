package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.booking.CheckoutService;
import com.danven.ticketbooking.booking.PaymentObservation;
import com.danven.ticketbooking.booking.PaymentWorkflowService;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.*;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.*;

import java.net.*;
import java.net.http.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

import javax.sql.DataSource;

/**
 * Two booking pools, two independent payment JVMs, a provider JVM and three privately credentialed PostgreSQL
 * databases. Booking and Payment coordinate only over Kafka; Payment's HTTP surface is read-only diagnostics.
 */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "payment.worker.enabled=false")
@org.springframework.test.annotation.DirtiesContext(
        classMode = org.springframework.test.annotation.DirtiesContext.ClassMode.AFTER_CLASS)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CheckoutIT {
    static final InventoryFixture inventory = new InventoryFixture();
    @Autowired com.danven.ticketbooking.catalog.CatalogService catalog;
    static final PostgreSQLContainer providerDb =
            new PostgreSQLContainer("postgres:18.6-alpine")
                    .withUsername("provider_test")
                    .withPassword("provider-fixture-password");
    static final PostgreSQLContainer paymentDb =
            new PostgreSQLContainer("postgres:18.6-alpine")
                    .withUsername("payment_test")
                    .withPassword("payment-fixture-password");
    static Process providerProcess, paymentProcess, otherPaymentProcess;
    static int providerPort, paymentPort, otherPaymentPort;

    static Map<String, String> providerEnvironment() {
        return Map.of(
                "SIMULATOR_DB_URL",
                providerDb.getJdbcUrl(),
                "SIMULATOR_DB_USER",
                providerDb.getUsername(),
                "SIMULATOR_DB_PASSWORD",
                providerDb.getPassword(),
                "SIMULATOR_TOKEN",
                "provider-secret",
                "SIMULATOR_FAULTS_ENABLED",
                "true");
    }

    static Map<String, String> paymentEnvironment() {
        return Map.of(
                "PAYMENT_DB_URL",
                paymentDb.getJdbcUrl(),
                "PAYMENT_DB_USER",
                paymentDb.getUsername(),
                "PAYMENT_DB_PASSWORD",
                paymentDb.getPassword(),
                "BOOKING_PAYMENT_TOKEN",
                "booking-secret",
                "PROVIDER_TOKEN",
                "provider-secret",
                "PROVIDER_URL",
                "http://localhost:" + providerPort,
                "KAFKA_BOOTSTRAP",
                inventory.kafka.getBootstrapServers(),
                "KAFKA_SECURITY_PROTOCOL",
                "PLAINTEXT");
    }

    static Process startPayment(int port) throws Exception {
        return ServiceProcesses.start(
                "payment",
                port,
                paymentEnvironment(),
                "/actuator/health/readiness",
                "--payment.poll-delay-ms=100",
                "--messaging.relay-delay-ms=50",
                "--messaging.session-timeout-ms=6000",
                "--messaging.heartbeat-interval-ms=1000");
    }

    @DynamicPropertySource
    static void services(DynamicPropertyRegistry properties) throws Exception {
        inventory.start(properties);
        providerDb.start();
        paymentDb.start();
        providerPort = ServiceProcesses.port();
        paymentPort = ServiceProcesses.port();
        otherPaymentPort = ServiceProcesses.port();
        providerProcess = ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
        paymentProcess = startPayment(paymentPort);
        properties.add("messaging.relay-delay-ms", () -> "50");
        properties.add("messaging.session-timeout-ms", () -> "6000");
        properties.add("messaging.heartbeat-interval-ms", () -> "1000");
    }

    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired DataSource source;
    @Autowired CheckoutService service;
    @Autowired org.springframework.transaction.PlatformTransactionManager transactions;
    @Autowired PaymentWorkflowService workflow;
    @Autowired KafkaListenerEndpointRegistry listeners;
    ConfigurableApplicationContext second;
    int secondPort;
    JdbcTemplate ledger, financial;

    @BeforeAll
    void replicas() throws Exception {
        for (String implementation :
                List.of(
                        "com.danven.payment.PaymentApplication",
                        "com.danven.paymentsimulator.SimulatorApplication",
                        "com.danven.ticketbooking.integrations.payment.BookingPaymentRecovery",
                        "com.danven.ticketbooking.integrations.payment.PaymentServiceClient")) {
            assertThatThrownBy(() -> Class.forName(implementation))
                    .as("Booking must not package service/retired HTTP-driver implementation; use clean verify")
                    .isInstanceOf(ClassNotFoundException.class);
        }
        ledger =
                new JdbcTemplate(
                        new DriverManagerDataSource(
                                providerDb.getJdbcUrl(), providerDb.getUsername(), providerDb.getPassword()));
        financial =
                new JdbcTemplate(
                        new DriverManagerDataSource(
                                paymentDb.getJdbcUrl(), paymentDb.getUsername(), paymentDb.getPassword()));
        otherPaymentProcess = startPayment(otherPaymentPort);
        restartBooking();
    }

    /** A second Booking pool on the same database; the primary context relays and consumes Kafka for both. */
    void restartBooking() throws Exception {
        if (second != null) {
            second.close();
        }
        try (var c = source.getConnection()) {
            second =
                    new SpringApplication(TicketBookingApplication.class)
                            .run(
                                    "--spring.profiles.active=demo",
                                    "--server.port=0",
                                    "--spring.datasource.url=" + c.getMetaData().getURL(),
                                    "--spring.datasource.username=" + c.getMetaData().getUserName(),
                                    "--spring.datasource.password=test",
                                    "--inventory.url=http://localhost:" + inventory.port,
                                    "--inventory.read-token=read-fixture-token",
                                    "--payment.worker.enabled=false");
            secondPort = ((WebServerApplicationContext) second).getWebServer().getPort();
        }
    }

    @AfterAll
    void stop() {
        inventory.close();
        if (second != null) {
            second.close();
        }
        ServiceProcesses.stopAll();
        providerDb.stop();
        paymentDb.stop();
    }

    @BeforeEach
    void resetFault() throws Exception {
        // A failed test may exit while it has a process stopped; restore them so failures stay isolated.
        if (!providerProcess.isAlive()) {
            providerProcess = ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
        }
        if (!paymentProcess.isAlive()) {
            paymentProcess = startPayment(paymentPort);
        }
        if (!otherPaymentProcess.isAlive()) {
            otherPaymentProcess = startPayment(otherPaymentPort);
        }
        fault("SUCCESS", 0, false, false);
        var results = listeners.getListenerContainer("payment-result-listener");
        if (!results.isRunning()) {
            results.start();
        }
    }

    @Test
    void serverPricesPermanentBookingAndExistingAuthorizationArePreserved() throws Exception {
        try (var alice = new Browser("alice", port);
                var bob = new Browser("bob", secondPort);
                var anonymous = new Browser(null, port)) {
            UUID hold = hold(alice, 2);
            String key = key();
            var created =
                    alice.send(
                            "POST",
                            "/api/v1/checkouts",
                            Map.of("holdId", hold, "amountMinor", 1, "ownerId", UUID.randomUUID()),
                            key,
                            true);
            assertThat(created.statusCode()).isEqualTo(201);
            var c = tree(created);
            UUID checkout = id(c);
            assertThat(c.path("amountMinor").asLong()).isEqualTo(20000);
            assertThatThrownBy(
                            () ->
                                    jdbc.update(
                                            "UPDATE catalog.seat SET price_minor=999 WHERE occurrence_id=(SELECT occurrence_id FROM booking.hold WHERE id=?)",
                                            hold))
                    .hasMessageContaining("immutable");
            var confirmed = awaitCheckout(alice, checkout, "CONFIRMED");
            assertThat(confirmed.path("amountMinor").asLong()).isEqualTo(20000);
            assertThat(confirmed.path("deadline")).isEqualTo(c.path("deadline"));
            var bookingResponse =
                    alice.send("GET", "/api/v1/bookings/" + confirmed.path("bookingId").asText(), null, null, false);
            assertThat(bookingResponse.statusCode()).isEqualTo(200);
            var booking = tree(bookingResponse);
            assertThat(booking.path("checkoutId").asText()).isEqualTo(checkout.toString());
            assertThat(booking.path("amountMinor").asLong()).isEqualTo(20000);
            assertThat(booking.path("seats").size()).isEqualTo(2);
            for (var seat : booking.path("seats")) {
                assertThat(seat.path("priceMinor").asLong()).isEqualTo(10000);
            }
            assertThat(bob.send("GET", "/api/v1/checkouts/" + checkout, null, null, false).statusCode()).isEqualTo(404);
            assertThat(bob.create(hold, key).statusCode()).isEqualTo(404);
            assertThat(anonymous.send("GET", "/api/v1/checkouts/" + checkout, null, null, false).statusCode())
                    .isEqualTo(401);
            assertThat(alice.send("POST", "/api/v1/checkouts", Map.of("holdId", hold), key(), false).statusCode())
                    .isEqualTo(403);
            assertThat(alice.create(hold, "bad key").statusCode()).isEqualTo(400);
            assertThat(alice.create(hold, key).statusCode()).isEqualTo(200);
            assertThat(alice.create(hold(alice, 1), key).statusCode()).isEqualTo(409);
            expire(hold);
            var rejected = rehold(bob, hold);
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT outcome FROM booking.inventory_operation WHERE id=?",
                                    String.class,
                                    id(tree(rejected))))
                    .isEqualTo("REJECTED");
            assertThat(alice.send("DELETE", "/api/v1/holds/" + hold, null, null, true).statusCode()).isEqualTo(202);
            assertThat(count("booking.confirmed_booking", "checkout_id", checkout)).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT to_regclass('booking.payment_attempt') IS NULL", Boolean.class))
                    .isTrue();
        }
    }

    @Test
    void statusReadDoesNotScanEveryCheckoutsOperations() throws Exception {
        try (var alice = new Browser("alice", port)) {
            UUID checkout = id(tree(alice.create(hold(alice, 1), key())));
            awaitCheckout(alice, checkout, "CONFIRMED");
            UUID owner = jdbc.queryForObject("SELECT owner_id FROM booking.checkout WHERE id=?", UUID.class, checkout);
            new org.springframework.transaction.support.TransactionTemplate(transactions)
                    .executeWithoutResult(
                            s -> {
                                s.setRollbackOnly();
                                jdbc.update(
                                        "INSERT INTO booking.inventory_operation(id,owner_id,kind,aggregate_type,aggregate_id,"
                                                + "hold_id,checkout_id,catalog_version,content_hash,command,outcome)"
                                                + " SELECT gen_random_uuid(),?,'Fixture','hold',gen_random_uuid(),"
                                                + "gen_random_uuid(),gen_random_uuid(),1,'h','{}','ACCEPTED'"
                                                + " FROM generate_series(1,5000)",
                                        owner);
                                jdbc.execute("ANALYZE booking.inventory_operation");
                                String read =
                                        "SELECT seq_tup_read FROM pg_stat_xact_user_tables WHERE relid='booking.inventory_operation'::regclass";
                                long before = jdbc.queryForObject(read, Long.class);
                                assertThat(service.get(owner, checkout).status()).isEqualTo("CONFIRMED");
                                assertThat(jdbc.queryForObject(read, Long.class) - before)
                                        .as("rows scanned for one status read")
                                        .isZero();
                            });
        }
    }

    @Test
    void sequentialDeclinesUseNewIdsAndOldRequestReplayNeverAdvancesGeneration() throws Exception {
        try (var alice = new Browser("alice", port)) {
            UUID hold = hold(alice, 1);
            fault("DECLINE", 0, false, false);
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c);
            var declined = awaitCheckout(alice, checkout, "DECLINED");
            UUID p1 = paymentId(declined);
            fault("DECLINE", 0, false, false);
            String retryKey = key();
            var r2 = alice.retry(checkout, p1, retryKey);
            assertThat(r2.statusCode()).isEqualTo(202);
            UUID request2 = id(tree(r2));
            assertThat(r2.headers().firstValue("Location"))
                    .contains("/api/v1/checkouts/" + checkout + "/payment-attempt-requests/" + request2);
            assertThat(id(tree(alice.retry(checkout, p1, retryKey)))).isEqualTo(request2);
            var d2 = awaitCheckout(alice, checkout, "DECLINED");
            UUID p2 = paymentId(d2);
            assertThat(p2).isNotEqualTo(p1);
            assertThat(alice.retry(checkout, p2, retryKey).statusCode()).isEqualTo(409);
            var r3 = alice.retry(checkout, p2, key());
            assertThat(r3.statusCode()).isEqualTo(202);
            assertThat(id(tree(alice.retry(checkout, p1, key())))).isEqualTo(request2);
            var paid = awaitCheckout(alice, checkout, "CONFIRMED");
            assertThat(paymentId(paid)).isNotIn(p1, p2);
            assertThat(paid.path("deadline")).isEqualTo(c.path("deadline"));
            assertThat(attempts(checkout)).isEqualTo(3);
        }
    }

    @Test
    void concurrentBookingRequestsConvergeAcrossReplicasAndPaymentRefusesHttpCommands() throws Exception {
        try (var alice = new Browser("alice", port);
                var replica = new Browser("alice", secondPort)) {
            UUID hold = hold(alice, 1);
            fault("DECLINE", 0, false, false);
            String shared = key();
            var created = cohort(8, i -> (i % 2 == 0 ? alice : replica).create(hold, i < 4 ? shared : key()));
            assertThat(created.stream().map(r -> id(tree(r))).distinct()).hasSize(1);
            assertThat(created.stream().filter(r -> r.statusCode() == 201).count()).isEqualTo(1);
            UUID checkout = id(tree(created.getFirst()));
            UUID p1 = paymentId(awaitCheckout(alice, checkout, "DECLINED"));
            String sharedRetry = key();
            var requests =
                    cohort(8, i -> (i % 2 == 0 ? alice : replica).retry(checkout, p1, i < 4 ? sharedRetry : key()));
            assertThat(requests.stream().map(r -> id(tree(r))).distinct()).hasSize(1);
            assertThat(requests.stream().filter(r -> r.statusCode() == 202).count()).isEqualTo(1);
            // The retired HTTP driver routes are gone on every Payment replica: no HTTP path creates money movement.
            var body = Map.of("amountMinor", 10000, "currency", "SGD", "holdDeadline", Instant.now().plusSeconds(60));
            for (int target : List.of(paymentPort, otherPaymentPort)) {
                assertThat(internal(target, "POST", "/checkouts/" + checkout + "/attempts", body, key(), true)
                                .statusCode())
                        .isIn(404, 405);
                assertThat(internal(target, "POST", "/payments/" + p1 + "/refunds", Map.of("checkoutId", checkout),
                                        key(), true)
                                .statusCode())
                        .isIn(404, 405);
            }
            awaitCheckout(alice, checkout, "CONFIRMED");
            assertThat(attempts(checkout)).isEqualTo(2);
        }
    }

    @Test
    void providerLostResponseUnknownOutcomeAndIndependentRestartsReusePaymentIdentity() throws Exception {
        try (var alice = new Browser("alice", port)) {
            fault("SUCCESS", 60000, true, false);
            var c = tree(alice.create(hold(alice, 1), key()));
            UUID checkout = id(c);
            UUID payment = awaitAssigned(alice, checkout);
            awaitProvider(payment, "PENDING");
            assertThat(alice.retry(checkout, payment, key()).statusCode()).isEqualTo(409);
            assertThat(financial.queryForObject("SELECT status FROM payment.attempt WHERE id=?", String.class, payment))
                    .isEqualTo("PENDING");
            ServiceProcesses.stop(providerProcess);
            providerProcess =
                    ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
            ServiceProcesses.stop(paymentProcess);
            paymentProcess = startPayment(paymentPort);
            restartBooking();
            ledger.update("UPDATE simulator.payment SET complete_at=clock_timestamp() WHERE id=?", payment);
            forceFinancialDue(payment);
            assertThat(awaitCheckout(alice, checkout, "CONFIRMED").path("paymentRequest").path("paymentId").asText())
                    .isEqualTo(payment.toString());
            assertThat(attempts(checkout)).isEqualTo(1);
        }
    }

    @Test
    void delayedPaymentResultsAreReconciledWithTheOriginalOperation() throws Exception {
        try (var alice = new Browser("alice", port)) {
            UUID hold = hold(alice, 1);
            var results = listeners.getListenerContainer("payment-result-listener");
            results.stop();
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c), request = requestId(c);
            awaitCondition(() -> attempts(checkout) == 1);
            UUID payment = financial.queryForObject(
                    "SELECT id FROM payment.attempt WHERE checkout_id=?", UUID.class, checkout);
            awaitFinancial(payment, "SUCCEEDED");
            // Booking has not seen any result: the payment is unknown to it, so no successor or refund is possible.
            assertThat(alice.get(checkout).path("paymentRequest").path("paymentId").isNull()).isTrue();
            assertThat(alice.retry(checkout, UUID.randomUUID(), key()).statusCode()).isEqualTo(409);
            assertThat(alice.send("DELETE", "/api/v1/holds/" + hold, null, null, true).statusCode()).isEqualTo(202);
            jdbc.update("UPDATE booking.payment_request SET next_poll_at=clock_timestamp() WHERE id=?", request);
            workflow.reconcile();
            assertThat(jdbc.queryForObject(
                            "SELECT count(*) FROM messaging.outbox WHERE topic='payment.commands.v1' AND aggregate_id=?"
                                    + " AND body LIKE '%GetPaymentOperationStatus%'",
                            Integer.class,
                            checkout))
                    .isEqualTo(1);
            results.start();
            // Captured money after the hold was released is compensated, never reused for another hold.
            awaitCheckout(alice, checkout, "REFUNDED");
            assertThat(attempts(checkout)).isEqualTo(1);
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.refund WHERE payment_id=?", Integer.class, payment))
                    .isEqualTo(1);
        }
    }

    @Test
    void expiryLateSuccessLostRefundAndReplacementInventoryAreReconciled() throws Exception {
        try (var alice = new Browser("alice", port);
                var bob = new Browser("bob", secondPort)) {
            fault("SUCCESS", 60000, false, true);
            UUID hold = hold(alice, 2);
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c);
            UUID payment = awaitAssigned(alice, checkout);
            awaitProvider(payment, "PENDING");
            expire(hold);
            UUID replacement = id(tree(rehold(bob, hold)));
            ledger.update("UPDATE simulator.payment SET complete_at=clock_timestamp() WHERE id=?", payment);
            forceFinancialDue(payment);
            awaitCheckout(alice, checkout, "REFUNDED");
            assertThat(count("booking.seat_inventory", "hold_id", replacement)).isEqualTo(2);
            assertThat(count("booking.confirmed_booking", "checkout_id", checkout)).isZero();
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.refund WHERE payment_id=?", Integer.class, payment))
                    .isEqualTo(1);
        }
    }

    @Test
    void confirmedBookingSurvivesBookingCrashAndPaymentNeverRefundsOnSilence() throws Exception {
        try (var alice = new Browser("alice", port)) {
            var c = tree(alice.create(hold(alice, 1), key()));
            UUID checkout = id(c);
            var confirmed = awaitCheckout(alice, checkout, "CONFIRMED");
            UUID payment = paymentId(confirmed);
            restartBooking();
            financial.update(
                    "UPDATE payment.attempt SET next_poll_at=clock_timestamp(),phase_started_at=clock_timestamp()-interval '10 minutes' WHERE id=?",
                    payment);
            Thread.sleep(350);
            assertThat(
                            tree(internal(paymentPort, "GET", "/payments/" + payment, null, null, true))
                                    .path("status")
                                    .asText())
                    .isEqualTo("SUCCEEDED");
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.refund WHERE payment_id=?", Integer.class, payment))
                    .isZero();
            assertThat(alice.get(checkout).path("bookingId")).isEqualTo(confirmed.path("bookingId"));
        }
    }

    @Test
    void machineAuthenticationDatabaseIsolationAndImmutableDeclineAreEnforced() throws Exception {
        try (var alice = new Browser("alice", port)) {
            assertThat(internal(paymentPort, "GET", "/payments/" + UUID.randomUUID(), null, null, false).statusCode())
                    .isEqualTo(401);
            fault("DECLINE", 0, false, false);
            UUID checkout = id(tree(alice.create(hold(alice, 1), key())));
            UUID payment = paymentId(awaitCheckout(alice, checkout, "DECLINED"));
            awaitFinancial(payment, "DECLINED");
            assertThat(internal(paymentPort, "GET", "/payments/" + payment, null, null, true).statusCode())
                    .isEqualTo(200);
            assertThatThrownBy(
                            () -> financial.update("UPDATE payment.attempt SET status='SUCCEEDED' WHERE id=?", payment))
                    .hasMessageContaining("Invalid financial transition");
        }
        try (var connection = source.getConnection()) {
            var foreign =
                    new DriverManagerDataSource(
                            connection.getMetaData().getURL(), paymentDb.getUsername(), paymentDb.getPassword());
            assertThatThrownBy(foreign::getConnection).isInstanceOf(java.sql.SQLException.class);
        }
        assertThat(financial.queryForObject("SELECT to_regclass('booking.hold') IS NULL", Boolean.class)).isTrue();
        assertThat(ledger.queryForObject("SELECT to_regclass('payment.attempt') IS NULL", Boolean.class)).isTrue();
        assertThat(sim("GET", "/payments/" + UUID.randomUUID(), null, false).statusCode()).isEqualTo(401);
    }

    @Test
    void staleObservationsCannotDowngradeAndExpiredDeclineCannotCreateSuccessor() throws Exception {
        try (var alice = new Browser("alice", port)) {
            fault("DECLINE", 0, false, false);
            UUID hold = hold(alice, 1);
            UUID checkout = id(tree(alice.create(hold, key())));
            var declined = awaitCheckout(alice, checkout, "DECLINED");
            UUID p1 = paymentId(declined), oldRequest = requestId(declined);
            fault("DECLINE", 0, false, false);
            var r2 = alice.retry(checkout, p1, key());
            UUID next = id(tree(r2));
            service.apply(
                    service.work(oldRequest),
                    new PaymentObservation(
                            checkout,
                            p1,
                            null,
                            10000,
                            "SGD",
                            Instant.parse(declined.path("deadline").asText()),
                            "SUCCEEDED",
                            999,
                            false,
                            null),
                    false);
            assertThat(requestId(alice.get(checkout))).isEqualTo(next);
            var d2 = awaitCheckout(alice, checkout, "DECLINED");
            UUID p2 = paymentId(d2);
            expire(hold);
            assertThat(alice.retry(checkout, p2, key()).statusCode()).isEqualTo(409);
        }
    }

    @Test
    void bookingAndFinancialBudgetsRemainVisibleAndResumeExistingIds() throws Exception {
        try (var alice = new Browser("alice", port)) {
            fault("SUCCESS", 60000, false, false);
            var c = tree(alice.create(hold(alice, 1), key()));
            UUID checkout = id(c), request = requestId(c);
            UUID payment = awaitAssigned(alice, checkout);
            awaitProvider(payment, "PENDING");
            financial.update(
                    "UPDATE payment.attempt SET phase_started_at=clock_timestamp()-interval '3 minutes',next_poll_at=clock_timestamp() WHERE id=?",
                    payment);
            // Payment's attention reaches Booking as a versioned PaymentStateChanged.
            awaitCondition(() -> alice.get(checkout).path("status").asText().equals("ACTION_REQUIRED"));
            assertThat(alice.retry(checkout, payment, key()).statusCode()).isEqualTo(409);
            // Booking's own budget: after 24 unanswered status queries the request is visible attention.
            jdbc.update(
                    "UPDATE booking.payment_request SET poll_count=24,next_poll_at=clock_timestamp() WHERE id=?",
                    request);
            workflow.reconcile();
            assertThat(service.work(request).attention()).isTrue();
            ledger.update("UPDATE simulator.payment SET complete_at=clock_timestamp() WHERE id=?", payment);
            financial.update(
                    "UPDATE payment.attempt SET action_required=FALSE,version=version+1,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp(),poll_count=0 WHERE id=?",
                    payment);
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=FALSE,payment_attention=FALSE,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp(),poll_count=0 WHERE id=?",
                    request);
            awaitCheckout(alice, checkout, "CONFIRMED");
            assertThat(paymentId(alice.get(checkout))).isEqualTo(payment);
        }
    }

    @Test
    void answerArrivingAfterBookingStoppedWaitingResumesButInconsistencyStaysSticky() throws Exception {
        try (var alice = new Browser("alice", port)) {
            fault("SUCCESS", 60000, false, false);
            var c = tree(alice.create(hold(alice, 1), key()));
            UUID checkout = id(c), request = requestId(c);
            UUID payment = awaitAssigned(alice, checkout);
            awaitProvider(payment, "PENDING");
            var owned =
                    jdbc.queryForMap("SELECT amount_minor,deadline FROM booking.checkout WHERE id=?", checkout);
            var succeeded =
                    new PaymentObservation(
                            checkout,
                            payment,
                            null,
                            ((Number) owned.get("amount_minor")).longValue(),
                            "SGD",
                            ((java.sql.Timestamp) owned.get("deadline")).toInstant(),
                            "SUCCEEDED",
                            999,
                            false,
                            null);
            // An inconsistency is for a person: even an authoritative answer leaves it alone.
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=TRUE,last_error='Inconsistent payment version' WHERE id=?",
                    request);
            service.apply(service.work(request), succeeded, false);
            assertThat(service.work(request).attention()).isTrue();
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("ACTION_REQUIRED");
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=FALSE,last_error=NULL,poll_count=24,next_poll_at=clock_timestamp() WHERE id=?",
                    request);
            // Booking gives up after 24 unanswered queries, the way a lost Kafka result leaves it.
            workflow.reconcile();
            assertThat(service.work(request).attention()).isTrue();
            assertThat(jdbc.queryForObject(
                            "SELECT last_error FROM booking.payment_request WHERE id=?", String.class, request))
                    .isEqualTo("Payment status unresolved after 24 queries");
            // The answer then arrives (in production, a result restored after an acknowledged gap): no manual clear.
            ledger.update("UPDATE simulator.payment SET complete_at=clock_timestamp() WHERE id=?", payment);
            forceFinancialDue(payment);
            awaitCheckout(alice, checkout, "CONFIRMED");
            assertThat(paymentId(alice.get(checkout))).isEqualTo(payment);
            assertThat(attempts(checkout)).isEqualTo(1);
            assertThat(jdbc.queryForObject(
                            "SELECT action_required OR last_error IS NOT NULL FROM booking.payment_request WHERE id=?",
                            Boolean.class,
                            request))
                    .isFalse();
        }
    }

    /** Every committed checkout change stages its fact in the same transaction, so the newest fact always matches. */
    @AfterEach
    void factsMatchCheckouts() {
        assertThat(
                        jdbc.queryForList(
                                """
                SELECT c.id FROM booking.checkout c
                LEFT JOIN booking.confirmed_booking b ON b.checkout_id=c.id
                LEFT JOIN LATERAL (SELECT body::json->'payload' p FROM messaging.outbox o
                  WHERE o.stream_type='checkout-facts' AND o.aggregate_id=c.id ORDER BY o.sequence DESC LIMIT 1) f ON TRUE
                WHERE f.p IS NULL OR f.p->>'resolution'<>c.resolution OR (f.p->>'bookingId') IS DISTINCT FROM b.id::text
                """,
                                UUID.class))
                .as("checkouts whose newest fact is missing or stale")
                .isEmpty();
    }

    @Test
    void checkoutFactsPublishCompleteStateInOrderThroughCancellation() throws Exception {
        try (var alice = new Browser("alice", port)) {
            var confirmed = awaitCheckout(alice, id(tree(alice.create(hold(alice, 2), key()))), "CONFIRMED");
            UUID checkout = id(confirmed), booking = UUID.fromString(confirmed.path("bookingId").asText());
            String path = "/api/v1/bookings/" + booking + "/cancellation";
            assertThat(alice.send("POST", path, null, key(), true).statusCode()).isIn(200, 202);
            awaitCondition(() -> alice.get(checkout).path("status").asText().equals("CANCELLED"));

            var facts = checkoutFacts(checkout, 3);
            assertThat(facts.stream().map(f -> f.path("sequence").asLong())).containsExactly(1L, 2L, 3L);
            assertThat(facts.stream().map(f -> f.path("payload").path("resolution").asText()))
                    .containsExactly("OPEN", "CONFIRMED", "CANCELLED");
            var last = facts.getLast().path("payload");
            assertThat(last.path("checkoutId").asText()).isEqualTo(checkout.toString());
            assertThat(last.path("seatCount").asInt()).isEqualTo(2);
            assertThat(last.path("amountMinor").asLong()).isEqualTo(confirmed.path("amountMinor").asLong());
            assertThat(last.path("bookingId").asText()).isEqualTo(booking.toString());
            assertThat(last.path("confirmedAt").isNull()).isFalse();
            assertThat(last.path("cancelledAt").isNull()).isFalse();
            assertThat(facts.getFirst().path("payload").path("bookingId").isNull()).isTrue();
            assertThat(facts.getFirst().path("payload").path("occurrenceId").asText())
                    .isEqualTo(last.path("occurrenceId").asText());
        }
    }

    /** Reads a checkout's facts from Kafka, checking the record key is the checkout ID. */
    private List<JsonNode> checkoutFacts(UUID checkout, int expected) throws Exception {
        try (var consumer =
                new org.apache.kafka.clients.consumer.KafkaConsumer<String, String>(
                        Map.of(
                                "bootstrap.servers", inventory.kafka.getBootstrapServers(),
                                "enable.auto.commit", false,
                                "key.deserializer", org.apache.kafka.common.serialization.StringDeserializer.class,
                                "value.deserializer", org.apache.kafka.common.serialization.StringDeserializer.class))) {
            var partitions =
                    java.util.stream.IntStream.range(0, 3)
                            .mapToObj(i -> new org.apache.kafka.common.TopicPartition("booking.facts.v1", i))
                            .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var found = new ArrayList<JsonNode>();
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (found.size() < expected && System.nanoTime() < limit) {
                for (var r : consumer.poll(Duration.ofMillis(200))) {
                    if (r.key().equals(checkout.toString())) {
                        found.add(json.readTree(r.value()));
                    }
                }
            }
            return found;
        }
    }

    @Test
    void reconciliationSkipsCheckoutLockedByResultApplication() throws Exception {
        try (var alice = new Browser("alice", port)) {
            fault("SUCCESS", 60000, false, false);
            var c = tree(alice.create(hold(alice, 1), key()));
            UUID checkout = id(c), request = requestId(c);
            UUID payment = awaitAssigned(alice, checkout);
            awaitProvider(payment, "PENDING");
            try (var blocker = source.getConnection()) {
                // Holds the checkout lock the way result application does before touching the request.
                blocker.setAutoCommit(false);
                try (var lock = blocker.prepareStatement("SELECT id FROM booking.checkout WHERE id=? FOR UPDATE")) {
                    lock.setObject(1, checkout);
                    lock.executeQuery().close();
                }
                jdbc.update(
                        "UPDATE booking.payment_request SET poll_count=24,next_poll_at=clock_timestamp() WHERE id=?",
                        request);
                // Claiming the request first would wait on the checkout lock (the CI deadlock); it must skip instead.
                CompletableFuture.runAsync(workflow::reconcile).get(3, TimeUnit.SECONDS);
                assertThat(service.work(request).attention()).isFalse();
                assertThat(jdbc.queryForObject(
                                "SELECT poll_count FROM booking.payment_request WHERE id=?", Integer.class, request))
                        .isEqualTo(24);
                blocker.rollback();
            }
            workflow.reconcile();
            assertThat(service.work(request).attention()).isTrue();
            ledger.update("UPDATE simulator.payment SET complete_at=clock_timestamp() WHERE id=?", payment);
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=FALSE,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp(),poll_count=0 WHERE id=?",
                    request);
            awaitCheckout(alice, checkout, "CONFIRMED");
        }
    }

    @Test
    void confirmationRechecksDatabaseTimeAfterInventoryWait() throws Exception {
        try (var alice = new Browser("alice", port)) {
            UUID hold = hold(alice, 1);
            inventory.sql.update(
                    "UPDATE inventory.hold SET expires_at=clock_timestamp()+interval '4 seconds' WHERE id=?", hold);
            jdbc.update(
                    "UPDATE booking.hold SET expires_at=? WHERE id=?",
                    inventory.sql.queryForObject(
                            "SELECT expires_at FROM inventory.hold WHERE id=?", java.time.OffsetDateTime.class, hold),
                    hold);
            try (var blocker = inventory.sql.getDataSource().getConnection();
                    var statement =
                            blocker.prepareStatement(
                                    "SELECT seat_id FROM inventory.allocation WHERE hold_id=? FOR UPDATE")) {
                blocker.setAutoCommit(false);
                statement.setObject(1, hold);
                statement.executeQuery().close();
                // Payment succeeds while Inventory's finalization waits behind the seat lock.
                var c = tree(alice.create(hold, key()));
                UUID checkout = id(c), request = requestId(c);
                awaitFinancial(awaitAssigned(alice, checkout), "SUCCEEDED");
                awaitCondition(() -> service.work(request).phase().equals("INVENTORY"));
                while (Boolean.TRUE.equals(
                        inventory.sql.queryForObject(
                                "SELECT expires_at>clock_timestamp() FROM inventory.hold WHERE id=?",
                                Boolean.class,
                                hold))) {
                    Thread.sleep(20);
                }
                blocker.commit();
                awaitCheckout(alice, checkout, "REFUNDED");
                assertThat(count("booking.confirmed_booking", "checkout_id", checkout)).isZero();
            }
        }
    }

    @Test
    void concurrentReleaseAndDuplicateBookingWorkersProduceOneBusinessOutcome() throws Exception {
        try (var alice = new Browser("alice", port);
                var replica = new Browser("alice", secondPort)) {
            var other = second.getBean(PaymentWorkflowService.class);
            for (int round = 0; round < 5; round++) {
                UUID hold = hold(alice, 2);
                var c = tree(alice.create(hold, key()));
                UUID checkout = id(c), request = requestId(c);
                jdbc.update("UPDATE booking.payment_request SET next_poll_at=clock_timestamp() WHERE id=?", request);
                var outcomes =
                        cohort(
                                3,
                                i -> {
                                    if (i == 0) {
                                        return replica.send("DELETE", "/api/v1/holds/" + hold, null, null, true)
                                                .statusCode();
                                    }
                                    (i == 1 ? workflow : other).reconcile();
                                    return 200;
                                });
                assertThat(outcomes.getFirst()).isEqualTo(202);
                awaitCondition(
                        () -> Set.of("REFUNDED", "CONFIRMED").contains(alice.get(checkout).path("status").asText()));
                var terminal = alice.get(checkout);
                assertThat(attempts(checkout)).isEqualTo(1);
                assertThat(count("booking.confirmed_booking", "checkout_id", checkout))
                        .isEqualTo(terminal.path("status").asText().equals("CONFIRMED") ? 1 : 0);
            }
        }
    }

    @Test
    void definitiveUnacceptedDeadlineAndStaleVersionPreserveUnknownWorkRules() throws Exception {
        try (var alice = new Browser("alice", port)) {
            UUID hold = hold(alice, 1);
            jdbc.update("UPDATE booking.hold SET expires_at=clock_timestamp()+interval '2 seconds' WHERE id=?", hold);
            inventory.sql.update(
                    "UPDATE inventory.hold SET expires_at=? WHERE id=?",
                    jdbc.queryForObject(
                            "SELECT expires_at FROM booking.hold WHERE id=?", java.time.OffsetDateTime.class, hold),
                    hold);
            // Payment is offline, so the queued RequestPayment is first decided after the deadline.
            ServiceProcesses.stop(paymentProcess);
            ServiceProcesses.stop(otherPaymentProcess);
            UUID checkout = id(tree(alice.create(hold, key())));
            Thread.sleep(2100);
            paymentProcess = startPayment(paymentPort);
            otherPaymentProcess = startPayment(otherPaymentPort);
            awaitCheckout(alice, checkout, "EXPIRED");
            assertThat(attempts(checkout)).isZero();
            fault("SUCCESS", 60000, false, false);
            var pending = tree(alice.create(hold(alice, 1), key()));
            UUID pendingCheckout = id(pending), request = requestId(pending);
            UUID payment = awaitAssigned(alice, pendingCheckout);
            awaitProvider(payment, "PENDING");
            var current = alice.get(pendingCheckout);
            long version = current.path("paymentRequest").path("paymentVersion").asLong();
            service.apply(
                    service.work(request),
                    new PaymentObservation(
                            pendingCheckout,
                            payment,
                            null,
                            10000,
                            "SGD",
                            Instant.parse(current.path("deadline").asText()),
                            "DECLINED",
                            version - 1,
                            false,
                            null),
                    false);
            assertThat(alice.get(pendingCheckout).path("status").asText()).isEqualTo("PAYMENT_PENDING");
            ledger.update("UPDATE simulator.payment SET complete_at=clock_timestamp() WHERE id=?", payment);
            forceFinancialDue(payment);
            awaitCheckout(alice, pendingCheckout, "CONFIRMED");
        }
    }

    @Test
    void independentDependencyOutagesPreserveBookingFunctionalityAndRecoverAutomatically() throws Exception {
        try (var alice = new Browser("alice", port)) {
            ServiceProcesses.stop(paymentProcess);
            ServiceProcesses.stop(otherPaymentProcess);
            restartBooking(); // Booking must start without payment readiness.
            assertThat(alice.send("GET", "/api/v1/events", null, null, false).statusCode()).isEqualTo(200);
            UUID hold = hold(alice, 1);
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c);
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("PAYMENT_PENDING");
            assertThat(alice.get(checkout).path("paymentRequest").path("paymentId").isNull()).isTrue();
            paymentProcess = startPayment(paymentPort);
            otherPaymentProcess = startPayment(otherPaymentPort);
            awaitCheckout(alice, checkout, "CONFIRMED");
            ServiceProcesses.stop(providerProcess);
            var duringProviderOutage = tree(alice.create(hold(alice, 1), key()));
            UUID nextCheckout = id(duringProviderOutage);
            UUID payment = awaitAssigned(alice, nextCheckout);
            awaitCondition(
                    () ->
                            financial.queryForObject(
                                    "SELECT poll_count>0 FROM payment.attempt WHERE id=?", Boolean.class, payment));
            assertThat(
                            tree(internal(paymentPort, "GET", "/payments/" + payment, null, null, true))
                                    .path("status")
                                    .asText())
                    .isEqualTo("PENDING");
            providerProcess =
                    ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
            forceFinancialDue(payment);
            awaitCheckout(alice, nextCheckout, "CONFIRMED");
        }
    }

    @Test
    void customerCancellationRefundSurvivesPaymentAndProviderOutagesAcrossRestarts() throws Exception {
        try (var alice = new Browser("alice", port);
                var aliceReplica = new Browser("alice", secondPort);
                var bob = new Browser("bob", port)) {
            UUID originalHold = hold(alice, 2);
            var confirmed = awaitCheckout(alice, id(tree(alice.create(originalHold, key()))), "CONFIRMED");
            UUID checkout = id(confirmed), request = requestId(confirmed), paymentId = paymentId(confirmed);
            var stale = service.work(request);
            String path = "/api/v1/bookings/" + confirmed.path("bookingId").asText() + "/cancellation";
            // Payment and its provider are down when the cancellation is accepted and the refund is owed.
            ServiceProcesses.stop(providerProcess);
            ServiceProcesses.stop(paymentProcess);
            ServiceProcesses.stop(otherPaymentProcess);
            var cancellations =
                    cohort(
                            6,
                            i ->
                                    (i % 2 == 0 ? alice : aliceReplica)
                                            .send(
                                                    "POST",
                                                    path,
                                                    null,
                                                    "cancel-" + checkout + "-" + (i < 3 ? 0 : i),
                                                    true));
            assertThat(cancellations.stream().filter(r -> r.statusCode() == 202).count()).isEqualTo(1);
            assertThat(cancellations).allSatisfy(r -> assertThat(r.statusCode()).isIn(200, 202));
            awaitCondition(() -> service.work(request).phase().equals("REFUND"));
            UUID command = service.work(request).refundCommand();
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("CANCELLED");
            UUID replacement = id(tree(rehold(bob, originalHold))); // Inventory released; Payment is unavailable.
            paymentProcess = startPayment(paymentPort);
            otherPaymentProcess = startPayment(otherPaymentPort);
            awaitCondition(
                    () ->
                            financial.queryForObject(
                                            "SELECT count(*) FROM payment.refund WHERE payment_id=?",
                                            Integer.class,
                                            paymentId)
                                    == 1);
            restartBooking();
            providerProcess =
                    ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
            try (var restartedAlice = new Browser("alice", secondPort)) {
                assertThat(restartedAlice.send("POST", path, null, "after-restart", true).statusCode()).isEqualTo(200);
            }
            var replacementConfirmed = awaitCheckout(bob, id(tree(bob.create(replacement, key()))), "CONFIRMED");
            forceFinancialDue(paymentId);
            awaitCondition(
                    () -> "REFUNDED".equals(alice.get(checkout).path("paymentRequest").path("paymentStatus").asText()));
            awaitProvider(paymentId, "REFUNDED");
            service.apply(stale, null, true);
            service.apply(stale, null, false);
            var result = tree(alice.send("POST", path, null, "final-replay", true));
            assertThat(result.path("refund").path("status").asText()).isEqualTo("REFUNDED");
            assertThat(result.path("refund").path("actionRequired").asBoolean()).isFalse();
            assertThat(service.work(request).refundCommand()).isEqualTo(command);
            assertThat(service.work(request).phase()).isEqualTo("DONE");
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.refund WHERE payment_id=?", Integer.class, paymentId))
                    .isEqualTo(1);
            assertThat(
                            count(
                                    "booking.seat_inventory",
                                    "booking_id",
                                    UUID.fromString(replacementConfirmed.path("bookingId").asText())))
                    .isEqualTo(2);
            assertThat(
                            count(
                                    "booking.booked_seat",
                                    "booking_id",
                                    UUID.fromString(confirmed.path("bookingId").asText())))
                    .isEqualTo(2);
        }
    }

    @Test
    void cancelledBookingKeepsTruthfulRefundStatusWhenBothRecoveryBudgetsExhaust() throws Exception {
        try (var alice = new Browser("alice", port)) {
            var confirmed = awaitCheckout(alice, id(tree(alice.create(hold(alice, 1), key()))), "CONFIRMED");
            UUID checkout = id(confirmed), request = requestId(confirmed), paymentId = paymentId(confirmed);
            String path = "/api/v1/bookings/" + confirmed.path("bookingId").asText() + "/cancellation";
            ServiceProcesses.stop(providerProcess);
            assertThat(alice.send("POST", path, null, key(), true).statusCode()).isEqualTo(202);
            awaitCondition(() -> service.work(request).phase().equals("REFUND"));
            awaitFinancial(paymentId, "REFUND_PENDING");
            financial.update(
                    "UPDATE payment.attempt SET phase_started_at=clock_timestamp()-interval '3 minutes',next_poll_at=clock_timestamp() WHERE id=?",
                    paymentId);
            awaitCondition(
                    () ->
                            financial.queryForObject(
                                    "SELECT action_required FROM payment.attempt WHERE id=?",
                                    Boolean.class,
                                    paymentId));
            // Payment's attention is a version change; wait until Booking has applied it, otherwise the
            // reconciliation claim correctly skips the checkout that result application still holds locked.
            awaitCondition(
                    () ->
                            jdbc.queryForObject(
                                    "SELECT payment_attention FROM booking.payment_request WHERE id=?",
                                    Boolean.class,
                                    request));
            jdbc.update(
                    "UPDATE booking.payment_request SET poll_count=24,next_poll_at=clock_timestamp() WHERE id=?",
                    request);
            workflow.reconcile();
            assertThat(service.work(request).attention()).isTrue();
            var replay = tree(alice.send("POST", path, null, key(), true));
            assertThat(replay.path("status").asText()).isEqualTo("CANCELLED");
            assertThat(replay.path("refund").path("status").asText()).isEqualTo("PENDING");
            assertThat(replay.path("refund").path("actionRequired").asBoolean()).isTrue();
            providerProcess =
                    ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=FALSE,payment_attention=FALSE,generation=generation+1,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp(),poll_count=0 WHERE id=?",
                    request);
            financial.update(
                    "UPDATE payment.attempt SET action_required=FALSE,version=version+1,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp() WHERE id=?",
                    paymentId);
            awaitCondition(() -> service.work(request).phase().equals("DONE"));
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("CANCELLED");
            assertThat(
                            financial.queryForObject(
                                    "SELECT status FROM payment.attempt WHERE id=?", String.class, paymentId))
                    .isEqualTo("REFUNDED");
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.refund WHERE payment_id=?", Integer.class, paymentId))
                    .isEqualTo(1);
        }
    }

    private JsonNode awaitCheckout(Browser browser, UUID checkout, String expected) throws Exception {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        JsonNode state = browser.get(checkout);
        while (System.nanoTime() < limit && !state.path("status").asText().equals(expected)) {
            Thread.sleep(50);
            state = browser.get(checkout);
        }
        assertThat(state.path("status").asText())
                .withFailMessage("checkout %s: %s; ledger %s", checkout, state, ledger.queryForList(
                        "SELECT id,status,deadline,complete_at,created_at,clock_timestamp() now FROM simulator.payment"
                                + " ORDER BY created_at DESC LIMIT 4"))
                .isEqualTo(expected);
        return state;
    }

    private int attempts(UUID checkout) {
        return financial.queryForObject("SELECT count(*) FROM payment.attempt WHERE checkout_id=?", Integer.class, checkout);
    }

    private UUID awaitAssigned(Browser browser, UUID checkout) throws Exception {
        awaitCondition(() -> !browser.get(checkout).path("paymentRequest").path("paymentId").isNull());
        return paymentId(browser.get(checkout));
    }

    private void awaitFinancial(UUID payment, String status) throws Exception {
        awaitCondition(
                () ->
                        financial
                                .queryForObject("SELECT status FROM payment.attempt WHERE id=?", String.class, payment)
                                .equals(status));
    }

    private void awaitProvider(UUID payment, String status) throws Exception {
        awaitCondition(
                () ->
                        ledger.queryForObject(
                                        "SELECT count(*) FROM simulator.payment WHERE id=? AND status=?",
                                        Integer.class,
                                        payment,
                                        status)
                                == 1);
    }

    private void forceFinancialDue(UUID payment) {
        financial.update("UPDATE payment.attempt SET next_poll_at=clock_timestamp() WHERE id=?", payment);
    }

    @FunctionalInterface
    interface Condition {
        boolean test() throws Exception;
    }

    private void awaitCondition(Condition condition) throws Exception {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < limit) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Condition did not become true");
    }

    private UUID requestId(JsonNode checkout) {
        return id(checkout.path("paymentRequest"));
    }

    private UUID paymentId(JsonNode checkout) {
        return UUID.fromString(checkout.path("paymentRequest").path("paymentId").asText());
    }

    private HttpResponse<String> internal(int target, String method, String path, Object body, String key, boolean auth)
            throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            var r =
                    HttpRequest.newBuilder(URI.create("http://localhost:" + target + "/internal/v1" + path))
                            .timeout(Duration.ofSeconds(8))
                            .header("Content-Type", "application/json")
                            .header("Cookie", "SESSION=customer-cookie");
            if (auth) {
                r.header("Authorization", "Bearer booking-secret");
            }
            if (key != null) {
                r.header("Idempotency-Key", key);
            }
            return client.send(
                    r.method(
                                    method,
                                    body == null
                                            ? HttpRequest.BodyPublishers.noBody()
                                            : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }
    }

    // Shared HTTP/fixture helpers follow; no payment service implementation dependency.
    private UUID hold(Browser browser, int seats) throws Exception {
        UUID event = UUID.randomUUID();
        var ids = new ArrayList<UUID>();
        jdbc.update(
                "INSERT INTO catalog.event_occurrence VALUES (?,'Checkout test','Hall',clock_timestamp()+interval '1 day','SGD')",
                event);
        for (int i = 0; i < seats; i++) {
            UUID seat = UUID.randomUUID();
            ids.add(seat);
            jdbc.update("INSERT INTO catalog.seat VALUES (?,?,?,10000)", event, seat, "S" + i);
        }
        catalog.publish(event);
        awaitCondition(() -> catalog.status(event).status().equals("INVENTORY_READY"));
        var result = browser.send("POST", "/api/v1/holds", Map.of("occurrenceId", event, "seatIds", ids), key(), true);
        assertThat(result.statusCode()).isIn(200, 202);
        UUID hold = id(tree(result));
        awaitInventory(hold);
        return hold;
    }

    private HttpResponse<String> rehold(Browser browser, UUID oldHold) throws Exception {
        UUID event = jdbc.queryForObject("SELECT occurrence_id FROM booking.hold WHERE id=?", UUID.class, oldHold);
        var seats = jdbc.queryForList("SELECT seat_id FROM booking.hold_seat WHERE hold_id=?", UUID.class, oldHold);
        var response =
                browser.send("POST", "/api/v1/holds", Map.of("occurrenceId", event, "seatIds", seats), key(), true);
        awaitInventory(id(tree(response)));
        return response;
    }

    private void awaitInventory(UUID hold) throws Exception {
        awaitCondition(
                () ->
                        !jdbc.queryForObject(
                                        "SELECT outcome FROM booking.inventory_operation WHERE id=?",
                                        String.class,
                                        hold)
                                .equals("PENDING"));
    }

    private void expire(UUID hold) {
        inventory.sql.update(
                "UPDATE inventory.hold SET created_at=clock_timestamp()-interval '6 minutes',expires_at=clock_timestamp()-interval '1 minute' WHERE id=?",
                hold);
    }

    private int count(String table, String column, UUID id) {
        return (table.equals("booking.seat_inventory") ? inventory.sql : jdbc)
                .queryForObject(
                        "SELECT count(*) FROM "
                                + (table.equals("booking.seat_inventory") ? "inventory.allocation" : table)
                                + " WHERE "
                                + column
                                + "=?",
                        Integer.class,
                        id);
    }

    private String key() {
        return UUID.randomUUID().toString();
    }

    private UUID id(JsonNode node) {
        return UUID.fromString(node.path("id").asText());
    }

    private JsonNode tree(HttpResponse<String> r) {
        return json.readTree(r.body());
    }

    private void fault(String outcome, long delay, boolean lose, boolean refundLose) throws Exception {
        assertThat(
                        sim(
                                        "PUT",
                                        "/faults/next",
                                        Map.of(
                                                "outcome",
                                                outcome,
                                                "delayMillis",
                                                delay,
                                                "loseResponse",
                                                lose,
                                                "loseRefundResponse",
                                                refundLose),
                                        true)
                                .statusCode())
                .isEqualTo(200);
    }

    private HttpResponse<String> sim(String method, String path, Object body, boolean auth) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            var r =
                    HttpRequest.newBuilder(URI.create("http://localhost:" + providerPort + path))
                            .timeout(Duration.ofSeconds(5))
                            .header("Content-Type", "application/json");
            if (auth) {
                r.header("Authorization", "Bearer provider-secret");
            }
            return client.send(
                    r.method(
                                    method,
                                    body == null
                                            ? HttpRequest.BodyPublishers.noBody()
                                            : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }
    }

    @FunctionalInterface
    interface Task<T> {
        T run(int i) throws Exception;
    }

    private <T> List<T> cohort(int size, Task<T> task) throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var gate = new CountDownLatch(1);
            var futures = new ArrayList<Future<T>>();
            for (int i = 0; i < size; i++) {
                final int index = i;
                futures.add(
                        pool.submit(
                                () -> {
                                    gate.await();
                                    return task.run(index);
                                }));
            }
            gate.countDown();
            var results = new ArrayList<T>();
            for (var f : futures) {
                results.add(f.get(30, TimeUnit.SECONDS));
            }
            return results;
        }
    }

    private final class Browser implements AutoCloseable {
        final HttpClient client =
                HttpClient.newBuilder().cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL)).build();
        final int target;
        String csrf;

        Browser(String user, int target) throws Exception {
            this.target = target;
            csrf = tree(send("GET", "/api/v1/auth/csrf", null, null, false)).path("token").asText();
            if (user != null) {
                var login =
                        HttpRequest.newBuilder(uri("/api/v1/auth/login"))
                                .header("Content-Type", "application/x-www-form-urlencoded")
                                .header("X-CSRF-TOKEN", csrf)
                                .POST(
                                        HttpRequest.BodyPublishers.ofString(
                                                "username=" + user + "&password=demo-password"))
                                .build();
                assertThat(client.send(login, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
                csrf = tree(send("GET", "/api/v1/auth/csrf", null, null, false)).path("token").asText();
            }
        }

        HttpResponse<String> create(UUID hold, String key) throws Exception {
            return send("POST", "/api/v1/checkouts", Map.of("holdId", hold), key, true);
        }

        HttpResponse<String> retry(UUID checkout, UUID previous, String key) throws Exception {
            return send(
                    "POST",
                    "/api/v1/checkouts/" + checkout + "/payment-attempts",
                    Map.of("previousPaymentId", previous),
                    key,
                    true);
        }

        JsonNode get(UUID checkout) throws Exception {
            var r = send("GET", "/api/v1/checkouts/" + checkout, null, null, false);
            assertThat(r.statusCode()).isEqualTo(200);
            return tree(r);
        }

        HttpResponse<String> send(String method, String path, Object body, String key, boolean token) throws Exception {
            var r =
                    HttpRequest.newBuilder(uri(path))
                            .timeout(Duration.ofSeconds(15))
                            .header("Content-Type", "application/json");
            if (key != null) {
                r.header("Idempotency-Key", key);
            }
            if (token) {
                r.header("X-CSRF-TOKEN", csrf);
            }
            return client.send(
                    r.method(
                                    method,
                                    body == null
                                            ? HttpRequest.BodyPublishers.noBody()
                                            : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        URI uri(String path) {
            return URI.create("http://localhost:" + target + path);
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
