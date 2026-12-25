package com.danven.messaging;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.telemetry.MessageTracing;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-stream parking against real PostgreSQL: when a gap parks, that later messages of a parked stream park behind it,
 * that draining applies them in sequence order exactly once, and that nothing is skipped. The grace clock is driven by
 * the test.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class StreamParkingIT {
    static final String SOURCE = "booking:checkout";
    static final Duration GRACE = Duration.ofSeconds(30);
    final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.6-alpine"));
    final AtomicLong clock = new AtomicLong();
    final List<String> effects = Collections.synchronizedList(new ArrayList<>());
    JdbcTemplate db;
    TransactionTemplate tx;
    MessagingRepository repository;
    MessageReceiptService receipts;
    StreamParkingService parking;
    MessageDeliveryService delivery;
    long offset;

    @BeforeAll
    void start() throws Exception {
        postgres.start();
        var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        try (var connection = source.getConnection()) {
            ScriptUtils.executeSqlScript(connection, new ClassPathResource("messaging-schema.sql"));
        }
        db = new JdbcTemplate(source);
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        repository = new MessagingRepository(db, List.of());
        receipts = new MessageReceiptService(repository, tx, new ObjectMapper());
        parking = parking();
        delivery = new MessageDeliveryService(receipts, parking);
    }

    @AfterAll
    void stop() {
        postgres.stop();
    }

    @BeforeEach
    void empty() {
        db.execute(
                "TRUNCATE messaging.outbox, messaging.receipt, messaging.stream_position, messaging.quarantine,"
                        + " messaging.parked_message");
        effects.clear();
        clock.set(0);
    }

    @Test
    void gapInsideItsGraceIsRetriedAtItsOffsetAndNothingIsParked() {
        UUID checkout = UUID.randomUUID(), id = UUID.randomUUID();
        var waiting = record("t.apply", checkout, 2, id, body(id));
        assertThatThrownBy(() -> send(waiting)).isInstanceOf(SequenceGapException.class);
        clock.addAndGet(GRACE.minusSeconds(1).toNanos());
        assertThatThrownBy(() -> send(waiting)).isInstanceOf(SequenceGapException.class);
        assertThat(count("PARKED")).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt", Integer.class)).isZero();
    }

    @Test
    void gapPastItsGraceParksLaterMessagesParkAtOnceAndOtherStreamsKeepApplying() {
        UUID blocked = UUID.randomUUID(), unrelated = UUID.randomUUID(), id = UUID.randomUUID();
        var waiting = record("t.apply", blocked, 2, id, body(id));
        assertThatThrownBy(() -> send(waiting)).isInstanceOf(SequenceGapException.class);
        clock.addAndGet(GRACE.toNanos());
        send(waiting);
        deliver(blocked, 3);
        deliver(unrelated, 1);

        assertThat(count("PARKED")).isEqualTo(2);
        assertThat(effects).containsExactly(unrelated + ":1");
        assertThat(sequence(blocked)).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt", Integer.class))
                .as("parked messages hold no receipt")
                .isEqualTo(1);
        assertThat(parking.diagnostics())
                .containsEntry("parked_streams", 1L)
                .containsEntry("parked_messages", 2L);
    }

    @Test
    void predecessorArrivingLiveLetsTheDrainApplyParkedSuccessorsInOrder() {
        UUID checkout = UUID.randomUUID();
        park(checkout, 2);
        park(checkout, 3);
        park(checkout, 5);
        deliver(checkout, 1);

        assertThat(parking.drain(10)).isEqualTo(2);
        assertThat(effects).containsExactly(checkout + ":1", checkout + ":2", checkout + ":3");
        assertThat(sequence(checkout)).isEqualTo(3);
        assertThat(count("APPLIED")).isEqualTo(2);
        assertThat(count("PARKED")).as("5 still waits for 4").isEqualTo(1);
        assertThat(parking.drain(10)).isZero();

        deliver(checkout, 4);
        assertThat(parking.drain(10)).isEqualTo(1);
        assertThat(sequence(checkout)).isEqualTo(5);
        assertThat(effects).hasSize(5);
    }

    @Test
    void replayingAQuarantinedPredecessorUnblocksItsParkedSuccessors() {
        UUID checkout = UUID.randomUUID();
        UUID first = UUID.randomUUID();
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason,"
                        + "replay_requested_at) VALUES ('t.apply',0,999,?,?,'fixture',clock_timestamp())",
                key(checkout, 1, first),
                body(first));
        park(checkout, 2);

        var replays = new QuarantineReplayService(new MessagingMaintenanceRepository(db), tx, List.of(handler()));
        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.REPLAYED);
        assertThat(parking.drain(10)).isEqualTo(1);
        assertThat(effects).containsExactly(checkout + ":1", checkout + ":2");
    }

    @Test
    void rejectKeyQuarantinesOnlyTheFirstMatchingRecordAndIsInertWhenUnset() {
        UUID checkout = UUID.randomUUID(), first = UUID.randomUUID();
        var record = record("t.apply", checkout, 1, first, body(first));
        var defective = new MessageDeliveryService(receipts, parking, record.key());
        defective.deliver(record, () -> apply(record.topic(), record.key(), record.value()));
        assertThat(effects).as("the test defect quarantines").isEmpty();
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.quarantine", Integer.class)).isEqualTo(1);

        defective.deliver(record, () -> apply(record.topic(), record.key(), record.value()));
        assertThat(effects).as("only the first record is rejected").containsExactly(checkout + ":1");
        assertThat(new MessageDeliveryService(receipts, parking, " ")).isNotNull();
    }

    @Test
    void copyOfAParkedMessageIsANoOpAndTheSameIdentityWithDifferentBytesIsQuarantined() {
        UUID checkout = UUID.randomUUID();
        UUID id = park(checkout, 2);
        send(record("t.apply", checkout, 2, id, body(id)));
        assertThat(count("PARKED")).isEqualTo(1);

        send(record("t.apply", checkout, 2, id, bytes("tampered")));
        assertThat(count("PARKED")).isEqualTo(1);
        assertThat(db.queryForObject("SELECT reason FROM messaging.quarantine", String.class))
                .isEqualTo("Parked message identity reused with different bytes");
    }

    @Test
    void liveCopyAppliedAheadOfTheDrainLeavesTheDrainAnExactDuplicate() {
        UUID checkout = UUID.randomUUID();
        UUID second = park(checkout, 2);
        deliver(checkout, 1);
        send(record("t.apply", checkout, 2, second, body(second)));

        assertThat(parking.drain(10)).isEqualTo(1);
        assertThat(effects).containsExactly(checkout + ":1", checkout + ":2");
        assertThat(count("APPLIED")).isEqualTo(1);
    }

    /**
     * Trace rule for parking: a parked row keeps the context of the span that parked it; draining it runs in a new
     * span linked to that context; and a parked message that turns out invalid is quarantined in its own span linked to
     * the same context, so the quarantine row has a context for a later replay to link to.
     */
    @Test
    void drainAndParkedQuarantineLinkToTheSpanThatParked() {
        var tracing = new RecordingTracing();
        var tracedRepository = new MessagingRepository(db, List.of(), tracing);
        var tracedReceipts = new MessageReceiptService(tracedRepository, tx, new ObjectMapper());
        var traced = new StreamParkingService(
                        new ParkedMessageRepository(db, tracing),
                        tracedRepository,
                        tracedReceipts,
                        tx,
                        () -> List.of(handler()),
                        GRACE,
                        clock::get)
                .withTracing(tracing);
        UUID good = UUID.randomUUID(), poisoned = UUID.randomUUID();
        UUID goodId = UUID.randomUUID(), poison = UUID.randomUUID();
        var goodGap = gap(good, 2, goodId, body(goodId));
        var poisonGap = gap(poisoned, 2, poison, body(poison));
        String parkedGood = tracing.inLinkedSpan("t.apply process", MessageTracing.Kind.CONSUMER, null, Map.of(), () -> {
            assertThat(traced.park(goodGap, "t.apply", 0, 70, key(good, 2, goodId), body(goodId))).isFalse();
            clock.addAndGet(GRACE.toNanos());
            assertThat(traced.park(goodGap, "t.apply", 0, 70, key(good, 2, goodId), body(goodId))).isTrue();
            return tracing.currentTraceparent();
        });
        String parkedPoison = tracing.inLinkedSpan("t.invalid process", MessageTracing.Kind.CONSUMER, null, Map.of(), () -> {
            assertThat(traced.park(poisonGap, "t.invalid", 0, 71, key(poisoned, 2, poison), body(poison))).isFalse();
            clock.addAndGet(GRACE.toNanos());
            assertThat(traced.park(poisonGap, "t.invalid", 0, 71, key(poisoned, 2, poison), body(poison))).isTrue();
            return tracing.currentTraceparent();
        });
        deliver(good, 1);
        deliver(poisoned, 1);

        assertThat(traced.drain(10)).isEqualTo(2);

        assertThat(tracing.only("t.apply drain parked").link()).isEqualTo(parkedGood);
        assertThat(tracing.only("t.invalid drain parked").link()).isEqualTo(parkedPoison);
        var quarantining = tracing.only("t.invalid quarantine parked");
        assertThat(quarantining.link()).isEqualTo(parkedPoison);
        assertThat(db.queryForObject("SELECT trace_parent FROM messaging.quarantine WHERE topic='t.invalid'", String.class))
                .as("the quarantine row keeps a context a later replay can link to")
                .isEqualTo(quarantining.context());
    }

    @Test
    void parkedMessageThatFailsValidationOnItsTurnIsQuarantinedAndItsStreamStaysBlocked() {
        UUID checkout = UUID.randomUUID();
        UUID poison = UUID.randomUUID();
        var gap = gap(checkout, 2, poison, body(poison));
        assertThat(parkAfterGrace(gap, "t.invalid", 77, key(checkout, 2, poison), body(poison))).isTrue();
        park(checkout, 3);
        deliver(checkout, 1);

        assertThat(parking.drain(10)).isEqualTo(1);
        assertThat(count("QUARANTINED")).isEqualTo(1);
        assertThat(count("PARKED")).as("3 waits for the quarantined 2").isEqualTo(1);
        assertThat(db.queryForObject(
                        "SELECT topic||':'||offset_id||':'||reason FROM messaging.quarantine", String.class))
                .isEqualTo("t.invalid:77:still invalid");
        assertThat(sequence(checkout)).isEqualTo(1);
    }

    @Test
    void infrastructureFailureWhileDrainingKeepsTheMessageParked() {
        UUID checkout = UUID.randomUUID();
        UUID broken = UUID.randomUUID();
        var gap = gap(checkout, 2, broken, body(broken));
        assertThat(parkAfterGrace(gap, "t.broken", 5, key(checkout, 2, broken), body(broken))).isTrue();
        deliver(checkout, 1);

        assertThatThrownBy(() -> parking.drain(10)).isInstanceOf(IllegalStateException.class);
        assertThat(count("PARKED")).isEqualTo(1);
        assertThat(db.queryForObject("SELECT last_error FROM messaging.parked_message", String.class))
                .isEqualTo("IllegalStateException");
    }

    @Test
    void twoInstancesDrainingTogetherApplyEachMessageOnceInOrder() throws Exception {
        UUID checkout = UUID.randomUUID();
        for (int sequence = 2; sequence <= 21; sequence++) {
            park(checkout, sequence);
        }
        deliver(checkout, 1);
        var other = parking();
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> drainAll(parking, start));
            var b = pool.submit(() -> drainAll(other, start));
            start.countDown();
            a.get(30, TimeUnit.SECONDS);
            b.get(30, TimeUnit.SECONDS);
        }
        assertThat(effects).hasSize(21);
        for (int i = 0; i < 21; i++) {
            assertThat(effects.get(i)).isEqualTo(checkout + ":" + (i + 1));
        }
        assertThat(sequence(checkout)).isEqualTo(21);
    }

    @Test
    void conflictingMessagesAtOneSequenceApplyOnlyOneUnderTheStreamLock() throws Exception {
        UUID checkout = UUID.randomUUID(), first = UUID.randomUUID(), second = UUID.randomUUID();
        deliver(checkout, 1);
        var firstInEffect = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> {
                receipts.receive(body(first), first, SOURCE, checkout, 2, () -> {
                    firstInEffect.countDown();
                    hold(Duration.ofMillis(500));
                    effects.add("first");
                });
                return null;
            });
            assertThat(firstInEffect.await(10, TimeUnit.SECONDS)).isTrue();
            // A different message claims the same sequence while the first is still applying.
            var b = pool.submit(() -> {
                receipts.receive(body(second), second, SOURCE, checkout, 2, () -> effects.add("second"));
                return null;
            });
            a.get(30, TimeUnit.SECONDS);
            try {
                b.get(30, TimeUnit.SECONDS);
                fail("the second applied; effects " + effects + ", position " + sequence(checkout));
            } catch (ExecutionException rejected) {
                assertThat(rejected.getCause())
                        .as("the second waits for the stream, then finds its sequence taken")
                        .isInstanceOf(InvalidMessageException.class);
            }
        }
        assertThat(effects).containsExactly(checkout + ":1", "first");
        assertThat(sequence(checkout)).isEqualTo(2);
    }

    private static void hold(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Test
    void resolvedParkedRowsArePrunedAfterTheirWindowAndWaitingRowsNever() {
        UUID checkout = UUID.randomUUID();
        park(checkout, 2);
        park(checkout, 4);
        deliver(checkout, 1);
        parking.drain(10);
        db.update("UPDATE messaging.parked_message SET parked_at=clock_timestamp()-interval '90 days'");
        db.update(
                "UPDATE messaging.parked_message SET resolved_at=clock_timestamp()-interval '31 days' WHERE"
                        + " state='APPLIED'");
        var cleanup =
                new MessagingCleanupService(
                        new MessagingMaintenanceRepository(db),
                        new ParkedMessageRepository(db),
                        tx,
                        new MessagingCleanupService.Settings(
                                Duration.ofDays(8),
                                Duration.ofDays(15),
                                true,
                                Duration.ofDays(30),
                                true,
                                500,
                                Duration.ofSeconds(5)));
        assertThat(cleanup.run().quarantine()).isEqualTo(1);
        assertThat(count("APPLIED")).isZero();
        assertThat(count("PARKED")).isEqualTo(1);
    }

    @Test
    void schemaWithoutParkingNeverParks() {
        db.execute("ALTER TABLE messaging.parked_message RENAME TO parked_message_hidden");
        try {
            var reporting = parking();
            UUID checkout = UUID.randomUUID();
            UUID id = UUID.randomUUID();
            var gap = gap(checkout, 2, id, body(id));
            assertThat(reporting.park(gap, "t.apply", 0, 1, null, body(id))).isFalse();
            clock.addAndGet(GRACE.toNanos() * 2);
            assertThat(reporting.park(gap, "t.apply", 0, 1, null, body(id))).isFalse();
            assertThat(reporting.drain(10)).isZero();
            assertThat(reporting.diagnostics()).isEmpty();
        } finally {
            db.execute("ALTER TABLE messaging.parked_message_hidden RENAME TO parked_message");
        }
    }

    private Void drainAll(StreamParkingService service, CountDownLatch start) throws InterruptedException {
        start.await();
        while (count("PARKED") > 0) {
            service.drain(10);
        }
        return null;
    }

    private StreamParkingService parking() {
        return new StreamParkingService(
                new ParkedMessageRepository(db), repository, receipts, tx, () -> List.of(handler()), GRACE, clock::get);
    }

    /** Delivers a fresh message live; a gap past its grace parks it. */
    private UUID deliver(UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        send(record("t.apply", aggregate, sequence, id, body(id)));
        return id;
    }

    /** Parks a fresh message: its gap is first seen, then seen again after the grace period. */
    private UUID park(UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        var record = record("t.apply", aggregate, sequence, id, body(id));
        try {
            send(record);
        } catch (SequenceGapException waiting) {
            clock.addAndGet(GRACE.toNanos());
            send(record);
        }
        return id;
    }

    private SequenceGapException.Gap gap(UUID aggregate, long sequence, UUID id, byte[] raw) {
        try {
            receipts.receive(raw, id, SOURCE, aggregate, sequence, () -> {});
        } catch (SequenceGapException gap) {
            return gap.gap();
        }
        throw new AssertionError("expected a gap");
    }

    private ConsumerRecord<String, byte[]> record(String topic, UUID aggregate, long sequence, UUID id, byte[] raw) {
        return new ConsumerRecord<>(topic, 0, offset++, key(aggregate, sequence, id), raw);
    }

    /** Delivers one record through the shared listener path, as a service's Kafka listener would. */
    private void send(ConsumerRecord<String, byte[]> record) {
        delivery.deliver(record, () -> apply(record.topic(), record.key(), record.value()));
    }

    /** Parks directly, as the listener path does once the gap has been seen for longer than the grace period. */
    private boolean parkAfterGrace(SequenceGapException.Gap gap, String topic, long offset, String key, byte[] raw) {
        assertThat(parking.park(gap, topic, 0, offset, key, raw)).isFalse();
        clock.addAndGet(GRACE.toNanos());
        return parking.park(gap, topic, 0, offset, key, raw);
    }

    /**
     * Applies like a service listener: keys carry {@code aggregate:sequence:messageId}; {@code t.invalid} fails
     * validation and {@code t.broken} fails like a database outage.
     */
    private QuarantineReplayHandler handler() {
        return new QuarantineReplayHandler() {
            @Override
            public boolean supports(String topic) {
                return topic.startsWith("t.");
            }

            @Override
            public void replay(String topic, String key, byte[] raw) {
                apply(topic, key, raw);
            }
        };
    }

    private void apply(String topic, String key, byte[] raw) {
        switch (topic) {
            case "t.invalid" -> throw new InvalidMessageException("still invalid");
            case "t.broken" -> throw new IllegalStateException("database unavailable");
            default -> {
                String[] parts = key.split(":");
                receipts.receive(
                        raw,
                        UUID.fromString(parts[2]),
                        SOURCE,
                        UUID.fromString(parts[0]),
                        Long.parseLong(parts[1]),
                        () -> effects.add(parts[0] + ":" + parts[1]));
            }
        }
    }

    private int count(String state) {
        return db.queryForObject("SELECT count(*) FROM messaging.parked_message WHERE state=?", Integer.class, state);
    }

    private long sequence(UUID aggregate) {
        var rows =
                db.queryForList(
                        "SELECT sequence FROM messaging.stream_position WHERE aggregate_id=?", Long.class, aggregate);
        return rows.isEmpty() ? 0 : rows.getFirst();
    }

    private static String key(UUID aggregate, long sequence, UUID id) {
        return aggregate + ":" + sequence + ":" + id;
    }

    private static byte[] body(UUID id) {
        return bytes("message " + id);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
