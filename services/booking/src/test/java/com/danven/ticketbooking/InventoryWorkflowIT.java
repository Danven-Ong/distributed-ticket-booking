package com.danven.ticketbooking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.booking.*;
import com.danven.ticketbooking.catalog.CatalogService;
import com.danven.ticketbooking.messaging.MessagingService;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.*;

import java.net.*;
import java.net.http.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;

/** Real HTTP, Kafka, PostgreSQL and two separately packaged Inventory processes. */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "payment.worker.enabled=false")
@org.springframework.test.annotation.DirtiesContext(
        classMode = org.springframework.test.annotation.DirtiesContext.ClassMode.AFTER_CLASS)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class InventoryWorkflowIT {
    static final InventoryFixture inventory = new InventoryFixture();

    @DynamicPropertySource
    static void services(DynamicPropertyRegistry p) throws Exception {
        inventory.start(p);
    }

    @AfterAll
    void close() {
        inventory.close();
    }

    @LocalServerPort int port;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;
    @Autowired CatalogService catalog;
    @Autowired CheckoutService checkouts;
    @Autowired MessagingService messages;
    @Autowired TransactionTemplate tx;
    @Autowired InventoryWorkflowRepository workflows;

    @Test
    void acceptanceIsPendingAndOwnerKeyBindingSurvivesInventoryOutage() throws Exception {
        var event = event(2);
        publish(event);
        ServiceProcesses.stop(inventory.first);
        ServiceProcesses.stop(inventory.second);
        try (var alice = new Browser("alice");
                var bob = new Browser("bob")) {
            String key = UUID.randomUUID().toString();
            var response = alice.hold(event, key);
            assertThat(response.statusCode()).isEqualTo(202);
            var pending = tree(response);
            UUID id = id(pending);
            assertThat(pending.path("creationStatus").asText()).isEqualTo("PENDING");
            assertThat(alice.get("/holds/" + id).statusCode()).isEqualTo(200);
            assertThat(bob.get("/holds/" + id).statusCode()).isEqualTo(404);
            assertThat(id(tree(alice.hold(event, key)))).isEqualTo(id);
            assertThat(
                            alice.post(
                                            "/holds",
                                            Map.of(
                                                    "occurrenceId",
                                                    event.id(),
                                                    "seatIds",
                                                    List.of(event.seats().getFirst())),
                                            key)
                                    .statusCode())
                    .isEqualTo(409);
            assertThat(alice.post("/checkouts", Map.of("holdId", id), UUID.randomUUID().toString()).statusCode())
                    .isEqualTo(409);
            inventory.first = inventory.launch(inventory.port);
            inventory.second = inventory.launch(inventory.otherPort);
            var active = awaitHold(alice, id);
            assertThat(active.path("status").asText()).isEqualTo("ACTIVE");
            assertThat(
                            Duration.between(
                                    Instant.parse(pending.path("createdAt").asText()),
                                    Instant.parse(active.path("expiresAt").asText())))
                    .isLessThanOrEqualTo(Duration.ofSeconds(298));
        } finally {
            if (inventory.first == null || !inventory.first.isAlive()) {
                inventory.first = inventory.launch(inventory.port);
            }
            if (inventory.second == null || !inventory.second.isAlive()) {
                inventory.second = inventory.launch(inventory.otherPort);
            }
        }
    }

    @Test
    void readinessAndAuthenticationGateCustomerAcceptance() throws Exception {
        var e = event(1);
        try (var alice = new Browser("alice");
                var anonymous = new Browser(null)) {
            assertThat(alice.hold(e, UUID.randomUUID().toString()).statusCode()).isEqualTo(409);
            assertThat(anonymous.hold(e, UUID.randomUUID().toString()).statusCode()).isEqualTo(401);
            publish(e);
            assertThat(alice.post("/holds", Map.of("occurrenceId", e.id(), "seatIds", List.of()), "empty").statusCode())
                    .isEqualTo(400);
            assertThat(
                            alice.post(
                                            "/holds",
                                            Map.of(
                                                    "occurrenceId",
                                                    e.id(),
                                                    "seatIds",
                                                    List.of(e.seats().getFirst(), e.seats().getFirst())),
                                            "duplicate")
                                    .statusCode())
                    .isEqualTo(400);
            var request =
                    HttpRequest.newBuilder(
                                    URI.create(
                                            "http://localhost:"
                                                    + inventory.port
                                                    + "/internal/v1/events/"
                                                    + e.id()
                                                    + "/availability"))
                            .GET()
                            .build();
            try (var http = HttpClient.newHttpClient()) {
                assertThat(http.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(401);
            }
        }
    }

    @Test
    void hotSeatCohortHasOneDurableWinnerAndDistinctSeatsProgress() throws Exception {
        var hot = event(1);
        publish(hot);
        var distinct = event(12);
        publish(distinct);
        try (var alice = new Browser("alice");
                var bob = new Browser("bob");
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var jobs = new ArrayList<Future<UUID>>();
            for (int n = 0; n < 12; n++) {
                final int i = n;
                jobs.add(
                        pool.submit(
                                () -> id(tree((i % 2 == 0 ? alice : bob).hold(hot, UUID.randomUUID().toString())))));
            }
            var ids = new ArrayList<UUID>();
            for (var job : jobs) {
                ids.add(job.get(15, TimeUnit.SECONDS));
            }
            await(() -> ids.stream().allMatch(id -> !outcome(id).equals("PENDING")));
            assertThat(ids.stream().filter(id -> outcome(id).equals("ACCEPTED")).count()).isEqualTo(1);
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.allocation WHERE occurrence_id=? AND hold_id IS NOT NULL",
                                    Integer.class,
                                    hot.id()))
                    .isEqualTo(1);
            jobs.clear();
            for (var seat : distinct.seats()) {
                jobs.add(
                        pool.submit(
                                () ->
                                        id(
                                                tree(
                                                        alice.post(
                                                                "/holds",
                                                                Map.of(
                                                                        "occurrenceId",
                                                                        distinct.id(),
                                                                        "seatIds",
                                                                        List.of(seat)),
                                                                UUID.randomUUID().toString())))));
            }
            for (var job : jobs) {
                assertThat(awaitHold(alice, job.get(15, TimeUnit.SECONDS)).path("status").asText()).isEqualTo("ACTIVE");
            }
        }
    }

    @Test
    void concurrentDuplicateKeysReturnOneOperationAndMultiSeatConflictChangesNothing() throws Exception {
        var e = event(3);
        publish(e);
        try (var alice = new Browser("alice");
                var bob = new Browser("bob");
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            String key = UUID.randomUUID().toString();
            var jobs = new ArrayList<Future<UUID>>();
            for (int n = 0; n < 8; n++) {
                jobs.add(
                        pool.submit(
                                () ->
                                        id(
                                                tree(
                                                        alice.post(
                                                                "/holds",
                                                                Map.of(
                                                                        "occurrenceId",
                                                                        e.id(),
                                                                        "seatIds",
                                                                        List.of(e.seats().get(1))),
                                                                key)))));
            }
            var ids = new HashSet<UUID>();
            for (var job : jobs) {
                ids.add(job.get(15, TimeUnit.SECONDS));
            }
            assertThat(ids).hasSize(1);
            awaitHold(alice, ids.iterator().next());
            UUID rejected = id(tree(bob.hold(e, UUID.randomUUID().toString())));
            await(() -> outcome(rejected).equals("REJECTED"));
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.allocation WHERE occurrence_id=? AND hold_id IS NOT NULL",
                                    Integer.class,
                                    e.id()))
                    .isEqualTo(1);
            assertThat(tree(bob.get("/holds/" + rejected)).path("reason").asText()).isEqualTo("SEATS_UNAVAILABLE");
        }
    }

    @Test
    void expiryAndStaleReleaseCannotEraseReplacementAndHistoryMembershipSurvives() throws Exception {
        var e = event(2);
        publish(e);
        try (var alice = new Browser("alice");
                var bob = new Browser("bob")) {
            UUID old = hold(alice, e);
            expire(old);
            UUID replacement = hold(bob, e);
            assertThat(alice.delete("/holds/" + old).statusCode()).isEqualTo(202);
            await(
                    () ->
                            count(
                                            "SELECT count(*) FROM booking.inventory_operation WHERE kind='ReleaseHold' AND hold_id=? AND outcome='ACCEPTED'",
                                            old)
                                    == 1);
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.allocation WHERE hold_id=?",
                                    Integer.class,
                                    replacement))
                    .isEqualTo(2);
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.hold_seat WHERE hold_id=?", Integer.class, old))
                    .isEqualTo(2);
            assertThat(tree(alice.get("/holds/" + old)).path("status").asText()).isEqualTo("EXPIRED");
        }
    }

    @Test
    void agedFutureAndMismatchedCatalogCommandsHaveDurableRejections() throws Exception {
        var e = event(1);
        publish(e);
        UUID owner = owner("alice");
        var binding = catalog.status(e.id());
        for (var scenario : List.of("OLD", "FUTURE", "HASH")) {
            UUID hold = UUID.randomUUID(), operation = UUID.randomUUID();
            Instant issued =
                    Instant.now().minusSeconds(scenario.equals("OLD") ? 40 : scenario.equals("FUTURE") ? -20 : 0);
            var a = new Allocation(owner, e.id(), hold, null, null, null, e.seats(), issued, null, null, null, null);
            send(
                    operation,
                    "CreateHold",
                    "hold",
                    hold,
                    binding.version(),
                    scenario.equals("HASH") ? "0".repeat(64) : binding.contentHash(),
                    a);
            await(
                    () ->
                            inventory.sql.queryForObject(
                                            "SELECT count(*) FROM inventory.operation WHERE id=?",
                                            Integer.class,
                                            operation)
                                    == 1);
            assertThat(inventoryResult(operation).path("outcome").asText()).isEqualTo("REJECTED");
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.hold WHERE id=?", Integer.class, hold))
                    .isZero();
        }
    }

    /**
     * A CreateHold quarantined long ago and replayed now behaves like a very late delivery: Inventory decides from its
     * own database time, so the aged command gets the deterministic rejection and never becomes a stale hold.
     */
    @Test
    void replayedAgedHoldCommandIsRejectedNeverAStaleHold() throws Exception {
        var e = event(1);
        publish(e);
        var binding = catalog.status(e.id());
        UUID hold = UUID.randomUUID(), operation = UUID.randomUUID();
        var a =
                new Allocation(
                        owner("alice"),
                        e.id(),
                        hold,
                        null,
                        null,
                        null,
                        e.seats(),
                        Instant.now().minusSeconds(600),
                        null,
                        null,
                        null,
                        null);
        // The exact bytes Booking would publish; rolled back, so Kafka never carries this command.
        String body =
                tx.execute(
                        s -> {
                            messages.workflow(
                                    "CreateHold",
                                    operation,
                                    "hold",
                                    hold,
                                    operation,
                                    operation,
                                    binding.version(),
                                    binding.contentHash(),
                                    null,
                                    null,
                                    a);
                            s.setRollbackOnly();
                            return db.queryForObject(
                                    "SELECT body FROM messaging.outbox WHERE aggregate_id=? AND stream_type='hold'",
                                    String.class,
                                    hold);
                        });
        long offset = 3_000_000L + new java.util.Random().nextInt(1_000_000);
        inventory.sql.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason,"
                        + "replay_requested_at) VALUES ('inventory.commands.v1',0,?,?,?,'Unsupported allocation"
                        + " command',clock_timestamp())",
                offset,
                hold.toString(),
                body.getBytes(java.nio.charset.StandardCharsets.UTF_8));

        await(
                () ->
                        inventory.sql.queryForObject(
                                        "SELECT count(*) FROM messaging.quarantine WHERE offset_id=? AND"
                                                + " resolution='REPLAYED'",
                                        Integer.class,
                                        offset)
                                == 1);
        assertThat(inventoryResult(operation).path("outcome").asText()).isEqualTo("REJECTED");
        assertThat(inventory.sql.queryForObject("SELECT count(*) FROM inventory.hold WHERE id=?", Integer.class, hold))
                .isZero();
    }

    @Test
    void successfulPaymentWaitsForFinalizationAndMissingResultNeverAuthorizesRefund() throws Exception {
        var e = event(2);
        publish(e);
        try (var alice = new Browser("alice")) {
            UUID h = hold(alice, e);
            var c = tree(alice.post("/checkouts", Map.of("holdId", h), UUID.randomUUID().toString()));
            UUID checkout = id(c), request = id(c.path("paymentRequest"));
            // Hold the result stream's head to simulate successful Inventory commit with lost delivery.
            inventory.sql.execute(
                    "CREATE FUNCTION inventory.test_stall_results() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.topic='inventory.results.v1' THEN NEW.lease_until=clock_timestamp()+interval '1 hour'; END IF; RETURN NEW; END $$");
            inventory.sql.execute(
                    "CREATE TRIGGER test_stall_results BEFORE INSERT ON messaging.outbox FOR EACH ROW EXECUTE FUNCTION inventory.test_stall_results()");
            try {
                succeed(c);
                await(
                        () ->
                                inventory.sql.queryForObject(
                                                "SELECT count(*) FROM inventory.hold WHERE id=? AND booking_id IS NOT NULL",
                                                Integer.class,
                                                h)
                                        == 1);
                assertThat(tree(alice.get("/checkouts/" + checkout)).path("status").asText())
                        .isEqualTo("FINALIZATION_PENDING");
                assertThat(
                                db.queryForObject(
                                        "SELECT phase FROM booking.payment_request WHERE id=?", String.class, request))
                        .isEqualTo("INVENTORY");
                expire(h);
                db.update(
                        "UPDATE booking.inventory_operation SET next_query_at=clock_timestamp() WHERE checkout_id=?",
                        checkout);
                Thread.sleep(1200);
                assertThat(
                                db.queryForObject(
                                        "SELECT refund_command_id IS NULL FROM booking.payment_request WHERE id=?",
                                        Boolean.class,
                                        request))
                        .isTrue();
            } finally {
                inventory.sql.execute("DROP TRIGGER test_stall_results ON messaging.outbox");
                inventory.sql.execute("DROP FUNCTION inventory.test_stall_results()");
                inventory.sql.update(
                        "UPDATE messaging.outbox SET lease_until=NULL WHERE topic='inventory.results.v1' AND published_at IS NULL");
            }
            await(() -> count("SELECT count(*) FROM booking.confirmed_booking WHERE checkout_id=?", checkout) == 1);
            assertThat(tree(alice.get("/checkouts/" + checkout)).path("status").asText()).isEqualTo("CONFIRMED");
        }
    }

    @Test
    void finalizationRejectionCompensatesWithoutTakingReplacementSeats() throws Exception {
        var e = event(1);
        publish(e);
        try (var alice = new Browser("alice");
                var bob = new Browser("bob")) {
            UUID h = hold(alice, e);
            var c = tree(alice.post("/checkouts", Map.of("holdId", h), UUID.randomUUID().toString()));
            expire(h);
            UUID replacement = hold(bob, e);
            succeed(c);
            await(
                    () ->
                            "REFUND_REQUIRED"
                                    .equals(
                                            db.queryForObject(
                                                    "SELECT resolution FROM booking.checkout WHERE id=?",
                                                    String.class,
                                                    id(c))));
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT hold_id FROM inventory.allocation WHERE occurrence_id=?",
                                    UUID.class,
                                    e.id()))
                    .isEqualTo(replacement);
            assertThat(
                            db.queryForObject(
                                    "SELECT count(*) FROM booking.confirmed_booking WHERE checkout_id=?",
                                    Integer.class,
                                    id(c)))
                    .isZero();
        }
    }

    @Test
    void cancellationReleasesOnlyOriginalPurchaseAndResalePreservesBothHistories() throws Exception {
        var e = event(2);
        publish(e);
        try (var alice = new Browser("alice");
                var bob = new Browser("bob")) {
            UUID h = hold(alice, e);
            var c = tree(alice.post("/checkouts", Map.of("holdId", h), UUID.randomUUID().toString()));
            succeed(c);
            UUID booking = awaitBooking(id(c));
            var cancel = alice.post("/bookings/" + booking + "/cancellation", Map.of(), "cancel-" + booking);
            assertThat(cancel.statusCode()).isEqualTo(202);
            await(() -> count("SELECT count(*) FROM booking.cancellation WHERE booking_id=?", booking) == 1);
            UUID replacement = hold(bob, e);
            var next = tree(bob.post("/checkouts", Map.of("holdId", replacement), UUID.randomUUID().toString()));
            succeed(next);
            UUID nextBooking = awaitBooking(id(next));
            assertThat(tree(alice.get("/bookings/" + booking)).path("status").asText()).isEqualTo("CANCELLED");
            assertThat(tree(alice.get("/bookings/" + booking)).path("seats").size()).isEqualTo(2);
            assertThat(tree(bob.get("/bookings/" + nextBooking)).path("status").asText()).isEqualTo("CONFIRMED");
            alice.post("/bookings/" + booking + "/cancellation", Map.of(), "cancel-replay-" + booking);
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.allocation WHERE booking_id=?",
                                    Integer.class,
                                    nextBooking))
                    .isEqualTo(2);
            assertThat(
                            db.queryForObject(
                                    "SELECT refund_command_id IS NOT NULL FROM booking.payment_request WHERE checkout_id=?",
                                    Boolean.class,
                                    id(c)))
                    .isTrue();
        }
    }

    @Test
    void cancellationCutoffRejectionLeavesPurchaseAndFinancialStateIntact() throws Exception {
        var e = event(1);
        publish(e);
        try (var alice = new Browser("alice")) {
            UUID h = hold(alice, e);
            var c = tree(alice.post("/checkouts", Map.of("holdId", h), UUID.randomUUID().toString()));
            succeed(c);
            UUID booking = awaitBooking(id(c));
            inventory.sql.update(
                    "UPDATE inventory.catalog SET snapshot=jsonb_set(snapshot::jsonb,'{startsAt}','\"2000-01-01T00:00:00Z\"'::jsonb)::text WHERE occurrence_id=?",
                    e.id());
            alice.post("/bookings/" + booking + "/cancellation", Map.of(), UUID.randomUUID().toString());
            await(
                    () ->
                            count(
                                            "SELECT count(*) FROM booking.inventory_operation WHERE booking_id=? AND kind='CancelAllocation' AND outcome='REJECTED'",
                                            booking)
                                    == 1);
            assertThat(tree(alice.get("/bookings/" + booking)).path("status").asText()).isEqualTo("CONFIRMED");
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.allocation WHERE booking_id=?",
                                    Integer.class,
                                    booking))
                    .isEqualTo(1);
            assertThat(
                            db.queryForObject(
                                    "SELECT refund_command_id IS NULL FROM booking.payment_request WHERE checkout_id=?",
                                    Boolean.class,
                                    id(c)))
                    .isTrue();
        }
    }

    @Test
    void availabilityUsesInventorySnapshotAndNeverDisclosesOwnership() throws Exception {
        var e = event(3);
        publish(e);
        try (var alice = new Browser("alice");
                var anonymous = new Browser(null)) {
            UUID h =
                    id(
                            tree(
                                    alice.post(
                                            "/holds",
                                            Map.of("occurrenceId", e.id(), "seatIds", List.of(e.seats().getFirst())),
                                            UUID.randomUUID().toString())));
            awaitHold(alice, h);
            var response = anonymous.get("/events/" + e.id() + "/availability");
            assertThat(response.statusCode()).isEqualTo(200);
            var view = tree(response);
            assertThat(view.propertyNames()).containsExactlyInAnyOrder("occurrenceId", "startsAt", "asOf", "seats");
            assertThat(view.path("seats").size()).isEqualTo(3);
            int held = 0;
            for (var seat : view.path("seats")) {
                assertThat(seat.propertyNames()).containsExactlyInAnyOrder("id", "status");
                if (seat.path("status").asText().equals("HELD")) {
                    held++;
                }
            }
            assertThat(held).isEqualTo(1);
            try (var connection = inventory.sql.getDataSource().getConnection();
                    var statement = connection.createStatement()) {
                connection.setAutoCommit(false);
                statement.execute("UPDATE inventory.allocation SET hold_id=NULL WHERE occurrence_id='" + e.id() + "'");
                assertThat(tree(anonymous.get("/events/" + e.id() + "/availability")).path("seats").toString())
                        .contains("HELD");
                connection.rollback();
            }
        }
    }

    @Test
    void legacyAllocatorIsFencedAndInventoryDatabaseCannotReadBooking() throws Exception {
        assertThatThrownBy(
                        () ->
                                db.update(
                                        "INSERT INTO booking.legacy_seat_inventory(occurrence_id,seat_id) VALUES (?,?)",
                                        UUID.randomUUID(),
                                        UUID.randomUUID()))
                .hasMessageContaining("Allocation authority moved");
        assertThat(inventory.sql.queryForObject("SELECT to_regclass('booking.hold') IS NULL", Boolean.class)).isTrue();
        assertThat(db.queryForObject("SELECT to_regclass('inventory.hold') IS NULL", Boolean.class)).isTrue();
    }

    @Test
    void receiptAllocationOutcomeAndResultOutboxRollBackTogether() throws Exception {
        var e = event(1);
        publish(e);
        try (var alice = new Browser("alice")) {
            inventory.sql.execute("CREATE SEQUENCE inventory.test_failure_count");
            inventory.sql.execute(
                    "CREATE FUNCTION inventory.test_fail_result() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.topic='inventory.results.v1' THEN PERFORM nextval('inventory.test_failure_count'); RAISE EXCEPTION 'injected result persistence failure'; END IF; RETURN NEW; END $$");
            inventory.sql.execute(
                    "CREATE TRIGGER test_fail_result BEFORE INSERT ON messaging.outbox FOR EACH ROW EXECUTE FUNCTION inventory.test_fail_result()");
            UUID h;
            try {
                h = id(tree(alice.hold(e, UUID.randomUUID().toString())));
                await(
                        () ->
                                inventory.sql.queryForObject(
                                        "SELECT is_called FROM inventory.test_failure_count", Boolean.class));
                assertThat(
                                inventory.sql.queryForObject(
                                        "SELECT count(*) FROM inventory.hold WHERE id=?", Integer.class, h))
                        .isZero();
                assertThat(
                                inventory.sql.queryForObject(
                                        "SELECT count(*) FROM inventory.operation WHERE id=?", Integer.class, h))
                        .isZero();
                assertThat(outcome(h)).isEqualTo("PENDING");
            } finally {
                inventory.sql.execute("DROP TRIGGER test_fail_result ON messaging.outbox");
                inventory.sql.execute("DROP FUNCTION inventory.test_fail_result()");
                inventory.sql.execute("DROP SEQUENCE inventory.test_failure_count");
            }
            assertThat(awaitHold(alice, h).path("status").asText()).isEqualTo("ACTIVE");
        }
    }

    @Test
    void eventStartIsRecheckedAfterSeatLockWaitAndExpiryWorkerIsNotRequired() throws Exception {
        var e = event(1);
        db.update(
                "UPDATE catalog.event_occurrence SET starts_at=clock_timestamp()+interval '5 seconds' WHERE id=?",
                e.id());
        publish(e);
        try (var alice = new Browser("alice");
                var blocker = inventory.sql.getDataSource().getConnection();
                var lock =
                        blocker.prepareStatement(
                                "SELECT seat_id FROM inventory.allocation WHERE occurrence_id=? FOR UPDATE")) {
            blocker.setAutoCommit(false);
            lock.setObject(1, e.id());
            lock.executeQuery().close();
            UUID h = id(tree(alice.hold(e, UUID.randomUUID().toString())));
            while (db.queryForObject(
                    "SELECT starts_at>clock_timestamp() FROM catalog.event_occurrence WHERE id=?",
                    Boolean.class,
                    e.id())) {
                Thread.sleep(20);
            }
            blocker.commit();
            await(() -> outcome(h).equals("REJECTED"));
            assertThat(tree(alice.get("/holds/" + h)).path("reason").asText()).isEqualTo("EVENT_STARTED");
            assertThat(inventory.sql.queryForObject("SELECT count(*) FROM inventory.hold WHERE id=?", Integer.class, h))
                    .isZero();
        }
    }

    @Test
    void duplicateKafkaDeliveryAndNewMessageForSameOperationNeverExtendDeadline() throws Exception {
        var e = event(1);
        publish(e);
        try (var alice = new Browser("alice")) {
            UUID h = hold(alice, e);
            var before = tree(alice.get("/holds/" + h));
            String original =
                    db.queryForObject(
                            "SELECT body FROM messaging.outbox WHERE aggregate_id=? AND stream_type='hold' AND sequence=1",
                            String.class,
                            h);
            var m = json.readValue(original, Message.class);
            try (var producer =
                    new org.apache.kafka.clients.producer.KafkaProducer<String, byte[]>(
                            Map.of(
                                    "bootstrap.servers",
                                    inventory.kafka.getBootstrapServers(),
                                    "key.serializer",
                                    "org.apache.kafka.common.serialization.StringSerializer",
                                    "value.serializer",
                                    "org.apache.kafka.common.serialization.ByteArraySerializer"))) {
                producer.send(
                                new org.apache.kafka.clients.producer.ProducerRecord<>(
                                        "inventory.commands.v1",
                                        h.toString(),
                                        original.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                        .get(10, TimeUnit.SECONDS);
            }
            // A distinct envelope repeating the same operation returns the saved business outcome.
            send(
                    m.operationId(),
                    m.type(),
                    m.aggregateType(),
                    m.aggregateId(),
                    m.payload().catalogVersion(),
                    m.payload().contentHash(),
                    m.payload().allocation());
            await(
                    () ->
                            inventory.sql.queryForObject(
                                            "SELECT sequence FROM messaging.stream_position WHERE producer='booking:hold' AND aggregate_id=?",
                                            Long.class,
                                            h)
                                    >= 2);
            var after = tree(alice.get("/holds/" + h));
            assertThat(after.path("expiresAt")).isEqualTo(before.path("expiresAt"));
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.operation WHERE id=?", Integer.class, h))
                    .isEqualTo(1);
        }
    }

    @Test
    void liveReadsFailExplicitlyAndBoundedReconciliationNeverCompensatesOnSilence() throws Exception {
        var e = event(1);
        publish(e);
        try (var alice = new Browser("alice")) {
            UUID h = hold(alice, e);
            int refundsBefore =
                    db.queryForObject(
                            "SELECT count(*) FROM booking.payment_request WHERE phase='REFUND'", Integer.class);
            ServiceProcesses.stop(inventory.first);
            ServiceProcesses.stop(inventory.second);
            try {
                assertThat(alice.get("/holds/" + h).statusCode()).isEqualTo(503);
                assertThat(alice.get("/events/" + e.id() + "/availability").statusCode()).isEqualTo(503);
                // This remains a saved request, even when the reconciliation budget ends.
                UUID pending = id(tree(alice.hold(e, UUID.randomUUID().toString())));
                db.update(
                        "UPDATE booking.inventory_operation SET query_count=24,next_query_at=clock_timestamp() WHERE id=?",
                        pending);
                await(() -> outcome(pending).equals("ACTION_REQUIRED"));
                assertThat(tree(alice.get("/holds/" + pending)).path("status").asText()).isEqualTo("ACTION_REQUIRED");
                assertThat(
                                db.queryForObject(
                                        "SELECT count(*) FROM booking.payment_request WHERE phase='REFUND'",
                                        Integer.class))
                        .isEqualTo(refundsBefore);
            } finally {
                inventory.first = inventory.launch(inventory.port);
                inventory.second = inventory.launch(inventory.otherPort);
            }
        }
    }

    @Test
    void unsupportedCommandIsQuarantinedEvenWhileAllocationIsInactive() throws Exception {
        var e = event(1);
        publish(e);
        var binding = catalog.status(e.id());
        UUID id = UUID.randomUUID();
        inventory.sql.update("UPDATE inventory.authority SET active=FALSE WHERE singleton");
        try {
            var a =
                    new Allocation(
                            owner("alice"),
                            e.id(),
                            id,
                            null,
                            null,
                            null,
                            e.seats(),
                            Instant.now(),
                            null,
                            null,
                            null,
                            null);
            send(id, "UnsupportedAllocation", "hold", id, binding.version(), binding.contentHash(), a);
            await(
                    () ->
                            inventory.sql.queryForObject(
                                            "SELECT count(*) FROM messaging.quarantine WHERE reason='Unsupported allocation command'",
                                            Integer.class)
                                    > 0);
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.operation WHERE id=?", Integer.class, id))
                    .isZero();
            assertThat(
                            inventory.sql.queryForObject(
                                    "SELECT count(*) FROM inventory.hold WHERE id=?", Integer.class, id))
                    .isZero();
        } finally {
            inventory.sql.update("UPDATE inventory.authority SET active=TRUE WHERE singleton");
        }
    }

    @Test
    void malformedAcceptedHoldIsQuarantinedAndIndependentSuccessorOnSamePartitionProgresses() throws Exception {
        var e = event(2);
        publish(e);
        var binding = catalog.status(e.id());
        UUID owner = owner("alice"), poison = UUID.randomUUID(), successor = UUID.randomUUID();
        var poisonCommand = pendingHold(owner, poison, e.id(), List.of(e.seats().get(0)), binding);
        var successorCommand = pendingHold(owner, successor, e.id(), List.of(e.seats().get(1)), binding);
        Instant created = db.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
        // Only createdAt is missing; routing, Catalog binding and command echo are otherwise valid.
        var poisonRecord =
                sendResult(0, accepted(poisonCommand, binding, null, created.plusSeconds(290), created));
        var successorRecord =
                sendResult(0, accepted(successorCommand, binding, created, created.plusSeconds(290), created));
        await(() -> outcome(successor).equals("ACCEPTED") && committed(0) > successorRecord.offset());
        assertThat(
                        db.queryForObject(
                                "SELECT reason FROM messaging.quarantine WHERE topic='inventory.results.v1' AND"
                                        + " partition_id=0 AND offset_id=?",
                                String.class,
                                poisonRecord.offset()))
                .isEqualTo("Accepted hold is missing required fields");
        assertThat(outcome(poison)).isEqualTo("PENDING");
        assertThat(count("SELECT count(*) FROM booking.hold WHERE id=?", poison)).isZero();
        assertThat(count("SELECT count(*) FROM booking.hold_seat WHERE hold_id=?", poison)).isZero();
        assertThat(count("SELECT count(*) FROM booking.hold WHERE id=?", successor)).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM booking.hold_seat WHERE hold_id=?", successor)).isEqualTo(1);
    }

    /** Saves a CreateHold intent without its command, so Inventory never answers and reconciliation waits. */
    Allocation pendingHold(UUID owner, UUID hold, UUID occurrence, List<UUID> seats, CatalogService.Status binding) {
        var command =
                new Allocation(
                        owner,
                        occurrence,
                        hold,
                        null,
                        null,
                        null,
                        seats,
                        db.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant(),
                        null,
                        null,
                        null,
                        null);
        tx.executeWithoutResult(
                s -> {
                    workflows.insert(
                            hold,
                            owner,
                            "CreateHold",
                            UUID.randomUUID().toString(),
                            "hold",
                            hold,
                            binding.version(),
                            binding.contentHash(),
                            command);
                    db.update(
                            "UPDATE booking.inventory_operation SET next_query_at=clock_timestamp()+interval '1 hour'"
                                    + " WHERE id=?",
                            hold);
                });
        return command;
    }

    Message accepted(Allocation c, CatalogService.Status binding, Instant created, Instant expires, Instant decided) {
        var view =
                new HoldView(
                        c.holdId(),
                        c.ownerId(),
                        c.occurrenceId(),
                        c.seatIds(),
                        "ACTIVE",
                        created,
                        expires,
                        binding.version(),
                        binding.contentHash(),
                        c.seatIds().stream().map(seat -> new Price(seat, 10000)).toList(),
                        decided);
        var result =
                new Allocation(
                        c.ownerId(),
                        c.occurrenceId(),
                        c.holdId(),
                        null,
                        null,
                        null,
                        c.seatIds(),
                        c.requestedAt(),
                        null,
                        null,
                        view,
                        decided);
        return new Message(
                UUID.randomUUID(),
                c.holdId(),
                "InventoryOperationResult",
                1,
                "inventory",
                "hold",
                c.holdId(),
                1,
                c.holdId(),
                c.holdId(),
                decided,
                new Payload(binding.version(), binding.contentHash(), null, "ACCEPTED", null, result));
    }

    org.apache.kafka.clients.producer.RecordMetadata sendResult(int partition, Message m) throws Exception {
        try (var producer =
                new org.apache.kafka.clients.producer.KafkaProducer<String, byte[]>(
                        Map.of(
                                "bootstrap.servers",
                                inventory.kafka.getBootstrapServers(),
                                "key.serializer",
                                "org.apache.kafka.common.serialization.StringSerializer",
                                "value.serializer",
                                "org.apache.kafka.common.serialization.ByteArraySerializer"))) {
            return producer.send(
                            new org.apache.kafka.clients.producer.ProducerRecord<>(
                                    "inventory.results.v1",
                                    partition,
                                    m.aggregateId().toString(),
                                    json.writeValueAsBytes(m)))
                    .get(10, TimeUnit.SECONDS);
        }
    }

    long committed(int partition) {
        try (var admin =
                org.apache.kafka.clients.admin.Admin.create(
                        Map.of("bootstrap.servers", inventory.kafka.getBootstrapServers()))) {
            var offset =
                    admin.listConsumerGroupOffsets("booking-catalog-v1")
                            .partitionsToOffsetAndMetadata()
                            .get(5, TimeUnit.SECONDS)
                            .get(new org.apache.kafka.common.TopicPartition("inventory.results.v1", partition));
            return offset == null ? -1 : offset.offset();
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    @Test
    void completedCancellationKeepsItsIdentityAndBindsAdditionalRetryKeys() throws Exception {
        var first = event(1);
        publish(first);
        var second = event(1);
        publish(second);
        try (var alice = new Browser("alice")) {
            UUID h = hold(alice, first);
            var checkout = tree(alice.post("/checkouts", Map.of("holdId", h), UUID.randomUUID().toString()));
            succeed(checkout);
            UUID booking = awaitBooking(id(checkout));
            var accepted =
                    tree(alice.post("/bookings/" + booking + "/cancellation", Map.of(), UUID.randomUUID().toString()));
            await(() -> count("SELECT count(*) FROM booking.cancellation WHERE booking_id=?", booking) == 1);
            var completed = tree(alice.get("/bookings/" + booking)).path("cancellation");
            assertThat(completed.path("id")).isEqualTo(accepted.path("id"));
            String alias = UUID.randomUUID().toString();
            assertThat(alice.post("/bookings/" + booking + "/cancellation", Map.of(), alias).statusCode())
                    .isEqualTo(200);
            UUID h2 = hold(alice, second);
            var next = tree(alice.post("/checkouts", Map.of("holdId", h2), UUID.randomUUID().toString()));
            succeed(next);
            UUID nextBooking = awaitBooking(id(next));
            assertThat(alice.post("/bookings/" + nextBooking + "/cancellation", Map.of(), alias).statusCode())
                    .isEqualTo(409);
            assertThat(tree(alice.get("/bookings/" + nextBooking)).path("status").asText()).isEqualTo("CONFIRMED");
        }
    }

    Event event(int seats) {
        UUID id = UUID.randomUUID();
        db.update(
                "INSERT INTO catalog.event_occurrence VALUES (?,'Inventory test','Hall',clock_timestamp()+interval '1 day','SGD')",
                id);
        var ids = new ArrayList<UUID>();
        for (int n = 0; n < seats; n++) {
            UUID seat = UUID.randomUUID();
            ids.add(seat);
            db.update("INSERT INTO catalog.seat VALUES (?,?,?,?)", id, seat, "S" + n, 10000 + n);
        }
        return new Event(id, ids);
    }

    void publish(Event e) throws Exception {
        catalog.publish(e.id());
        await(() -> catalog.status(e.id()).status().equals("INVENTORY_READY"));
    }

    UUID owner(String name) {
        return db.queryForObject("SELECT id FROM auth.account WHERE username=?", UUID.class, name);
    }

    UUID hold(Browser b, Event e) throws Exception {
        var r = b.hold(e, UUID.randomUUID().toString());
        assertThat(r.statusCode()).isIn(200, 202);
        UUID h = id(tree(r));
        assertThat(awaitHold(b, h).path("status").asText()).isEqualTo("ACTIVE");
        return h;
    }

    JsonNode awaitHold(Browser b, UUID h) throws Exception {
        try {
            await(() -> !outcome(h).equals("PENDING"));
        } catch (AssertionError failure) {
            throw new AssertionError(
                    "Hold="
                            + db.queryForList(
                                    "SELECT outcome,reason,query_count FROM booking.inventory_operation WHERE id=?", h)
                            + " target="
                            + inventory.sql.queryForList("SELECT result FROM inventory.operation WHERE id=?", h)
                            + " quarantines="
                            + inventory.sql.queryForList("SELECT reason FROM messaging.quarantine")
                            + " pending outbox="
                            + db.queryForList(
                                    "SELECT sequence,published_at,lease_until FROM messaging.outbox WHERE aggregate_id=?",
                                    h),
                    failure);
        }
        return tree(b.get("/holds/" + h));
    }

    String outcome(UUID id) {
        return db.queryForObject("SELECT outcome FROM booking.inventory_operation WHERE id=?", String.class, id);
    }

    JsonNode inventoryResult(UUID id) {
        return json.readTree(
                inventory.sql.queryForObject("SELECT result FROM inventory.operation WHERE id=?", String.class, id));
    }

    int count(String sql, UUID id) {
        return db.queryForObject(sql, Integer.class, id);
    }

    void expire(UUID h) {
        inventory.sql.update(
                "UPDATE inventory.hold SET created_at=clock_timestamp()-interval '6 minutes',expires_at=clock_timestamp()-interval '1 minute' WHERE id=?",
                h);
    }

    void succeed(JsonNode c) {
        checkouts.apply(
                checkouts.work(id(c.path("paymentRequest"))),
                new PaymentObservation(
                        id(c),
                        UUID.randomUUID(),
                        null,
                        c.path("amountMinor").asLong(),
                        "SGD",
                        Instant.parse(c.path("deadline").asText()),
                        "SUCCEEDED",
                        1,
                        false,
                        null),
                false);
    }

    UUID awaitBooking(UUID checkout) throws Exception {
        await(() -> count("SELECT count(*) FROM booking.confirmed_booking WHERE checkout_id=?", checkout) == 1);
        return db.queryForObject("SELECT id FROM booking.confirmed_booking WHERE checkout_id=?", UUID.class, checkout);
    }

    void send(UUID operation, String type, String stream, UUID aggregate, long version, String hash, Allocation a) {
        tx.executeWithoutResult(
                s ->
                        messages.workflow(
                                type, operation, stream, aggregate, operation, operation, version, hash, null, null,
                                a));
    }

    void await(BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
        while (System.nanoTime() < end) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(30);
        }
        throw new AssertionError("Timed out awaiting durable outcome");
    }

    UUID id(JsonNode node) {
        return UUID.fromString(node.path("id").asText());
    }

    JsonNode tree(HttpResponse<String> r) {
        return json.readTree(r.body());
    }

    record Event(UUID id, List<UUID> seats) {}

    final class Browser implements AutoCloseable {
        final HttpClient http =
                HttpClient.newBuilder().cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL)).build();
        String csrf;

        Browser(String user) throws Exception {
            csrf = tree(get("/auth/csrf")).path("token").asText();
            if (user != null) {
                var r =
                        http.send(
                                HttpRequest.newBuilder(uri("/auth/login"))
                                        .header("Content-Type", "application/x-www-form-urlencoded")
                                        .header("X-CSRF-TOKEN", csrf)
                                        .POST(
                                                HttpRequest.BodyPublishers.ofString(
                                                        "username=" + user + "&password=demo-password"))
                                        .build(),
                                HttpResponse.BodyHandlers.ofString());
                assertThat(r.statusCode()).isEqualTo(200);
                csrf = tree(get("/auth/csrf")).path("token").asText();
            }
        }

        URI uri(String p) {
            return URI.create("http://localhost:" + port + "/api/v1" + p);
        }

        HttpResponse<String> get(String p) throws Exception {
            return send("GET", p, null, null);
        }

        HttpResponse<String> post(String p, Object body, String key) throws Exception {
            return send("POST", p, body, key);
        }

        HttpResponse<String> delete(String p) throws Exception {
            return send("DELETE", p, null, null);
        }

        HttpResponse<String> hold(Event e, String key) throws Exception {
            return post("/holds", Map.of("occurrenceId", e.id(), "seatIds", e.seats()), key);
        }

        HttpResponse<String> send(String method, String p, Object body, String key) throws Exception {
            var r =
                    HttpRequest.newBuilder(uri(p))
                            .timeout(Duration.ofSeconds(10))
                            .header("Content-Type", "application/json");
            if (csrf != null) {
                r.header("X-CSRF-TOKEN", csrf);
            }
            if (key != null) {
                r.header("Idempotency-Key", key);
            }
            return http.send(
                    r.method(
                                    method,
                                    body == null
                                            ? HttpRequest.BodyPublishers.noBody()
                                            : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        @Override
        public void close() {
            http.close();
        }
    }
}
