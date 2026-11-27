package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.booking.CheckoutService;
import com.danven.ticketbooking.booking.PaymentObservation;
import com.danven.ticketbooking.integrations.payment.*;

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
 * databases.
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
                "http://localhost:" + providerPort);
    }

    static Process startPayment(int port) throws Exception {
        return ServiceProcesses.start(
                "payment", port, paymentEnvironment(), "/actuator/health/readiness", "--payment.poll-delay-ms=100");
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
        properties.add("payment.url", () -> "http://localhost:" + paymentPort);
        properties.add("payment.token", () -> "booking-secret");
    }

    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired DataSource source;
    @Autowired CheckoutService service;
    @Autowired PaymentServiceClient payment;
    ConfigurableApplicationContext second;
    int secondPort;
    BookingPaymentRecovery recovery;
    JdbcTemplate ledger, financial;

    @BeforeAll
    void replicas() throws Exception {
        for (String implementation :
                List.of(
                        "com.danven.payment.PaymentApplication",
                        "com.danven.paymentsimulator.SimulatorApplication",
                        "com.danven.ticketbooking.integrations.payment.PaymentRecovery",
                        "com.danven.ticketbooking.integrations.payment.PaymentClient")) {
            assertThatThrownBy(() -> Class.forName(implementation))
                    .as("Booking must not package service/obsolete implementation; use clean verify")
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
        recovery = new BookingPaymentRecovery(service, payment);
    }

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
                                    "--payment.worker.enabled=false",
                                    "--payment.url=http://localhost:" + otherPaymentPort,
                                    "--payment.token=booking-secret");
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
        fault("SUCCESS", 0, false, false);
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
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.attempt WHERE checkout_id=?",
                                    Integer.class,
                                    checkout))
                    .isEqualTo(3);
        }
    }

    @Test
    void concurrentBookingAndDirectPaymentRequestsConvergeAcrossReplicas() throws Exception {
        try (var alice = new Browser("alice", port);
                var replica = new Browser("alice", secondPort)) {
            UUID hold = hold(alice, 1);
            String shared = key();
            var created = cohort(8, i -> (i % 2 == 0 ? alice : replica).create(hold, i < 4 ? shared : key()));
            assertThat(created.stream().map(r -> id(tree(r))).distinct()).hasSize(1);
            assertThat(created.stream().filter(r -> r.statusCode() == 201).count()).isEqualTo(1);
            UUID checkout = id(tree(created.getFirst()));
            fault("DECLINE", 0, false, false);
            UUID p1 = paymentId(awaitCheckout(alice, checkout, "DECLINED"));
            String sharedRetry = key();
            var requests =
                    cohort(8, i -> (i % 2 == 0 ? alice : replica).retry(checkout, p1, i < 4 ? sharedRetry : key()));
            assertThat(requests.stream().map(r -> id(tree(r))).distinct()).hasSize(1);
            assertThat(requests.stream().filter(r -> r.statusCode() == 202).count()).isEqualTo(1);
            var input = attemptInput(checkout, p1);
            var payments =
                    cohort(
                            8,
                            i ->
                                    internal(
                                            i % 2 == 0 ? paymentPort : otherPaymentPort,
                                            "POST",
                                            "/checkouts/" + checkout + "/attempts",
                                            input,
                                            i < 4 ? sharedRetry : key(),
                                            true));
            assertThat(payments.stream().map(r -> tree(r).path("paymentId").asText()).distinct()).hasSize(1);
            assertThat(payments.stream().filter(r -> r.statusCode() == 201).count()).isEqualTo(1);
            awaitCheckout(alice, checkout, "CONFIRMED");
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.attempt WHERE checkout_id=?",
                                    Integer.class,
                                    checkout))
                    .isEqualTo(2);
        }
    }

    @Test
    void providerLostResponseUnknownOutcomeAndIndependentRestartsReusePaymentIdentity() throws Exception {
        try (var alice = new Browser("alice", port)) {
            fault("SUCCESS", 60000, true, false);
            var c = tree(alice.create(hold(alice, 1), key()));
            UUID checkout = id(c), request = requestId(c);
            recovery.process(request);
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
            var restarted =
                    new BookingPaymentRecovery(
                            second.getBean(CheckoutService.class), second.getBean(PaymentServiceClient.class));
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < limit && !alice.get(checkout).path("status").asText().equals("CONFIRMED")) {
                restarted.process(request);
                Thread.sleep(50);
            }
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("CONFIRMED");
            assertThat(paymentId(alice.get(checkout))).isEqualTo(payment);
        }
    }

    @Test
    void lostPaymentServiceAcceptanceUsesSameCommandAndReleasesLocksBeforeHttp() throws Exception {
        var committed = new CountDownLatch(1);
        var proxy = stallAcceptance(paymentPort, committed);
        try (var alice = new Browser("alice", port);
                var slow =
                        new PaymentServiceClient(
                                json,
                                URI.create("http://localhost:" + proxy.getAddress().getPort()),
                                "booking-secret");
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            UUID hold = hold(alice, 1);
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c), request = requestId(c);
            var pending = pool.submit(() -> new BookingPaymentRecovery(service, slow).process(request));
            assertThat(committed.await(6, TimeUnit.SECONDS)).isTrue();
            assertThat(alice.send("DELETE", "/api/v1/holds/" + hold, null, null, true).statusCode()).isEqualTo(202);
            pending.get(8, TimeUnit.SECONDS);
            assertThat(alice.get(checkout).path("paymentRequest").path("paymentId").isNull()).isTrue();
            assertThat(alice.retry(checkout, UUID.randomUUID(), key()).statusCode()).isEqualTo(409);
            awaitCheckout(alice, checkout, "REFUNDED");
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.attempt WHERE checkout_id=?",
                                    Integer.class,
                                    checkout))
                    .isEqualTo(1);
        } finally {
            proxy.stop(0);
        }
    }

    @Test
    void expiryLateSuccessLostRefundAndReplacementInventoryAreReconciled() throws Exception {
        try (var alice = new Browser("alice", port);
                var bob = new Browser("bob", secondPort)) {
            fault("SUCCESS", 60000, false, true);
            UUID hold = hold(alice, 2);
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c), request = requestId(c);
            recovery.process(request);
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
        UUID checkout = UUID.randomUUID();
        var input = new LinkedHashMap<String, Object>();
        input.put("amountMinor", 100);
        input.put("currency", "SGD");
        input.put("holdDeadline", Instant.now().plusSeconds(300).toString());
        assertThat(
                        internal(paymentPort, "POST", "/checkouts/" + checkout + "/attempts", input, key(), false)
                                .statusCode())
                .isEqualTo(401);
        fault("DECLINE", 0, false, false);
        String key = key();
        var accepted = internal(paymentPort, "POST", "/checkouts/" + checkout + "/attempts", input, key, true);
        assertThat(accepted.statusCode()).isEqualTo(201);
        UUID payment = UUID.fromString(tree(accepted).path("paymentId").asText());
        awaitFinancial(payment, "DECLINED");
        input.put("amountMinor", 101);
        assertThat(internal(paymentPort, "POST", "/checkouts/" + checkout + "/attempts", input, key, true).statusCode())
                .isEqualTo(409);
        assertThatThrownBy(() -> financial.update("UPDATE payment.attempt SET status='SUCCEEDED' WHERE id=?", payment))
                .hasMessageContaining("Invalid financial transition");
        try (var connection = source.getConnection()) {
            var foreign =
                    new DriverManagerDataSource(
                            connection.getMetaData().getURL(), paymentDb.getUsername(), paymentDb.getPassword());
            assertThatThrownBy(foreign::getConnection).isInstanceOf(java.sql.SQLException.class);
        }
        assertThat(financial.queryForObject("SELECT to_regclass('booking.hold') IS NULL", Boolean.class)).isTrue();
        assertThat(ledger.queryForObject("SELECT to_regclass('payment.attempt') IS NULL", Boolean.class)).isTrue();
        assertThat(sim("GET", "/payments/" + payment, null, false).statusCode()).isEqualTo(401);
    }

    @Test
    void staleObservationsCannotDowngradeAndExpiredDeclineCannotCreateSuccessor() throws Exception {
        try (var alice = new Browser("alice", port)) {
            fault("DECLINE", 0, false, false);
            UUID hold = hold(alice, 1);
            UUID checkout = id(tree(alice.create(hold, key())));
            var declined = awaitCheckout(alice, checkout, "DECLINED");
            UUID p1 = paymentId(declined), oldRequest = requestId(declined);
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
            fault("DECLINE", 0, false, false);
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
            recovery.process(request);
            UUID payment = awaitAssigned(alice, checkout);
            awaitProvider(payment, "PENDING");
            financial.update(
                    "UPDATE payment.attempt SET phase_started_at=clock_timestamp()-interval '3 minutes',next_poll_at=clock_timestamp() WHERE id=?",
                    payment);
            awaitCondition(
                    () ->
                            financial.queryForObject(
                                    "SELECT action_required FROM payment.attempt WHERE id=?", Boolean.class, payment));
            recovery.process(request);
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("ACTION_REQUIRED");
            jdbc.update(
                    "UPDATE booking.payment_request SET phase_started_at=clock_timestamp()-interval '3 minutes' WHERE id=?",
                    request);
            recovery.process(request);
            assertThat(alice.retry(checkout, payment, key()).statusCode()).isEqualTo(409);
            ledger.update("UPDATE simulator.payment SET complete_at=clock_timestamp() WHERE id=?", payment);
            financial.update(
                    "UPDATE payment.attempt SET action_required=FALSE,version=version+1,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp(),poll_count=0 WHERE id=?",
                    payment);
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=FALSE,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp(),poll_count=0 WHERE id=?",
                    request);
            awaitCheckout(alice, checkout, "CONFIRMED");
            assertThat(paymentId(alice.get(checkout))).isEqualTo(payment);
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
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c), request = requestId(c);
            recovery.process(request);
            UUID payment = awaitAssigned(alice, checkout);
            awaitFinancial(payment, "SUCCEEDED");
            try (var blocker = inventory.sql.getDataSource().getConnection();
                    var statement =
                            blocker.prepareStatement(
                                    "SELECT seat_id FROM inventory.allocation WHERE hold_id=? FOR UPDATE")) {
                blocker.setAutoCommit(false);
                statement.setObject(1, hold);
                statement.executeQuery().close();
                var observed =
                        json.readValue(
                                internal(paymentPort, "GET", "/payments/" + payment, null, null, true).body(),
                                PaymentObservation.class);
                service.apply(service.work(request), observed, false);
                while (Boolean.TRUE.equals(
                        inventory.sql.queryForObject(
                                "SELECT expires_at>clock_timestamp() FROM inventory.hold WHERE id=?",
                                Boolean.class,
                                hold))) {
                    Thread.sleep(20);
                }
                blocker.commit();
            }
            awaitCheckout(alice, checkout, "REFUNDED");
            assertThat(count("booking.confirmed_booking", "checkout_id", checkout)).isZero();
        }
    }

    @Test
    void concurrentReleaseAndDuplicateBookingWorkersProduceOneBusinessOutcome() throws Exception {
        try (var alice = new Browser("alice", port);
                var replica = new Browser("alice", secondPort)) {
            var other =
                    new BookingPaymentRecovery(
                            second.getBean(CheckoutService.class), second.getBean(PaymentServiceClient.class));
            for (int round = 0; round < 5; round++) {
                UUID hold = hold(alice, 2);
                var c = tree(alice.create(hold, key()));
                UUID checkout = id(c), request = requestId(c);
                var outcomes =
                        cohort(
                                3,
                                i -> {
                                    if (i == 0) {
                                        return replica.send("DELETE", "/api/v1/holds/" + hold, null, null, true)
                                                .statusCode();
                                    }
                                    if (i == 1) {
                                        recovery.process(request);
                                    } else {
                                        other.process(request);
                                    }
                                    return 200;
                                });
                assertThat(outcomes.getFirst()).isEqualTo(202);
                awaitCondition(
                        () -> {
                            recovery.process(request);
                            return Set.of("REFUNDED", "CONFIRMED")
                                    .contains(alice.get(checkout).path("status").asText());
                        });
                var terminal = alice.get(checkout);
                assertThat(
                                financial.queryForObject(
                                        "SELECT count(*) FROM payment.attempt WHERE checkout_id=?",
                                        Integer.class,
                                        checkout))
                        .isEqualTo(1);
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
            var c = tree(alice.create(hold, key()));
            UUID checkout = id(c);
            Thread.sleep(2100);
            awaitCheckout(alice, checkout, "EXPIRED");
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.attempt WHERE checkout_id=?",
                                    Integer.class,
                                    checkout))
                    .isZero();
            fault("SUCCESS", 60000, false, false);
            var pending = tree(alice.create(hold(alice, 1), key()));
            UUID pendingCheckout = id(pending), request = requestId(pending);
            recovery.process(request);
            UUID payment = awaitAssigned(alice, pendingCheckout);
            awaitProvider(payment, "PENDING");
            recovery.process(request);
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
            UUID checkout = id(c), request = requestId(c);
            recovery.process(request);
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("PAYMENT_PENDING");
            assertThat(alice.get(checkout).path("paymentRequest").path("paymentId").isNull()).isTrue();
            paymentProcess = startPayment(paymentPort);
            otherPaymentProcess = startPayment(otherPaymentPort);
            awaitCheckout(alice, checkout, "CONFIRMED");
            ServiceProcesses.stop(providerProcess);
            var duringProviderOutage = tree(alice.create(hold(alice, 1), key()));
            UUID nextCheckout = id(duringProviderOutage), nextRequest = requestId(duringProviderOutage);
            recovery.process(nextRequest);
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
    void customerCancellationRecoversLostRefundAcceptanceAndProviderResponseAcrossRestarts() throws Exception {
        var committed = new CountDownLatch(1);
        var proxy = stallAcceptance(paymentPort, committed);
        try (var alice = new Browser("alice", port);
                var aliceReplica = new Browser("alice", secondPort);
                var bob = new Browser("bob", port);
                var pool = Executors.newVirtualThreadPerTaskExecutor();
                var slow =
                        new PaymentServiceClient(
                                json,
                                URI.create("http://localhost:" + proxy.getAddress().getPort()),
                                "booking-secret")) {
            fault("SUCCESS", 0, false, true);
            UUID originalHold = hold(alice, 2);
            var confirmed = awaitCheckout(alice, id(tree(alice.create(originalHold, key()))), "CONFIRMED");
            UUID checkout = id(confirmed), request = requestId(confirmed), paymentId = paymentId(confirmed);
            var stale = service.work(request);
            String path = "/api/v1/bookings/" + confirmed.path("bookingId").asText() + "/cancellation";
            ServiceProcesses.stop(providerProcess);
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
            var pending = pool.submit(() -> new BookingPaymentRecovery(service, slow).process(request));
            assertThat(committed.await(6, TimeUnit.SECONDS)).isTrue();
            UUID replacement = id(tree(rehold(bob, originalHold))); // HTTP is stalled, inventory is unlocked.
            pending.get(8, TimeUnit.SECONDS);
            assertThat(alice.get(checkout).path("status").asText()).isEqualTo("CANCELLED");
            assertThat(service.work(request).phase()).isEqualTo("REFUND");
            assertThat(
                            financial.queryForObject(
                                    "SELECT count(*) FROM payment.refund WHERE payment_id=?", Integer.class, paymentId))
                    .isEqualTo(1);
            ServiceProcesses.stop(paymentProcess);
            ServiceProcesses.stop(otherPaymentProcess);
            providerProcess =
                    ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
            paymentProcess = startPayment(paymentPort);
            otherPaymentProcess = startPayment(otherPaymentPort);
            restartBooking();
            // Reacquire a customer session through the restarted booking replica as well.
            try (var restartedAlice = new Browser("alice", secondPort)) {
                assertThat(restartedAlice.send("POST", path, null, "after-restart", true).statusCode()).isEqualTo(200);
            }
            var replacementCheckout = tree(bob.create(replacement, key()));
            var replacementConfirmed = awaitCheckout(bob, id(replacementCheckout), "CONFIRMED");
            awaitCondition(
                    () -> {
                        recovery.process(request);
                        return "REFUNDED"
                                .equals(alice.get(checkout).path("paymentRequest").path("paymentStatus").asText());
                    });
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
        } finally {
            proxy.stop(0);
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
            recovery.process(request);
            financial.update(
                    "UPDATE payment.attempt SET phase_started_at=clock_timestamp()-interval '3 minutes',next_poll_at=clock_timestamp() WHERE id=?",
                    paymentId);
            awaitCondition(
                    () ->
                            financial.queryForObject(
                                    "SELECT action_required FROM payment.attempt WHERE id=?",
                                    Boolean.class,
                                    paymentId));
            recovery.process(request);
            jdbc.update(
                    "UPDATE booking.payment_request SET phase_started_at=clock_timestamp()-interval '3 minutes' WHERE id=?",
                    request);
            recovery.process(request);
            assertThat(service.work(request).attention()).isTrue();
            var replay = tree(alice.send("POST", path, null, key(), true));
            assertThat(replay.path("status").asText()).isEqualTo("CANCELLED");
            assertThat(replay.path("refund").path("status").asText()).isEqualTo("PENDING");
            assertThat(replay.path("refund").path("actionRequired").asBoolean()).isTrue();
            assertThat(service.work(request).attention()).isTrue();
            providerProcess =
                    ServiceProcesses.start("payment-simulator", providerPort, providerEnvironment(), "/health");
            financial.update(
                    "UPDATE payment.attempt SET action_required=FALSE,version=version+1,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp() WHERE id=?",
                    paymentId);
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=FALSE,generation=generation+1,phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp() WHERE id=?",
                    request);
            awaitCondition(
                    () -> {
                        recovery.process(request);
                        return service.work(request).phase().equals("DONE");
                    });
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
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        JsonNode state = browser.get(checkout);
        while (System.nanoTime() < limit && !state.path("status").asText().equals(expected)) {
            recovery.process(requestId(state));
            Thread.sleep(50);
            state = browser.get(checkout);
        }
        assertThat(state.path("status").asText())
                .withFailMessage("checkout %s: %s", checkout, state)
                .isEqualTo(expected);
        return state;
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
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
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

    private Map<String, Object> attemptInput(UUID checkout, UUID previous) {
        var work =
                service.work(
                        jdbc.queryForObject(
                                "SELECT current_request_id FROM booking.checkout WHERE id=?", UUID.class, checkout));
        var input = new LinkedHashMap<String, Object>();
        input.put("amountMinor", work.amount());
        input.put("currency", work.currency());
        input.put("holdDeadline", work.deadline().toString());
        input.put("previousPaymentId", previous);
        return input;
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

    private com.sun.net.httpserver.HttpServer stallAcceptance(int target, CountDownLatch committed) throws Exception {
        var proxy = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress(0), 0);
        proxy.setExecutor(command -> Thread.startVirtualThread(command));
        proxy.createContext(
                "/",
                exchange -> {
                    try (exchange;
                            var client = HttpClient.newHttpClient()) {
                        var request =
                                HttpRequest.newBuilder(
                                                URI.create("http://localhost:" + target + exchange.getRequestURI()))
                                        .header("Authorization", "Bearer booking-secret")
                                        .header("Content-Type", "application/json")
                                        .header(
                                                "Idempotency-Key",
                                                exchange.getRequestHeaders().getFirst("Idempotency-Key"))
                                        .method(
                                                exchange.getRequestMethod(),
                                                HttpRequest.BodyPublishers.ofByteArray(
                                                        exchange.getRequestBody().readAllBytes()))
                                        .build();
                        var response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
                        committed.countDown();
                        Thread.sleep(2500);
                        exchange.sendResponseHeaders(response.statusCode(), response.body().length);
                        exchange.getResponseBody().write(response.body());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (java.io.IOException ignored) {
                    }
                });
        proxy.start();
        return proxy;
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
