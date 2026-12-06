package com.danven.messaging;

import static org.assertj.core.api.Assertions.*;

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
 * Acknowledging a lost stream sequence against real PostgreSQL: an accepted acknowledgement lets the parked successors
 * drain in order, every guard refuses on its own, a late copy of the acknowledged sequence is quarantined (before and
 * after receipt cleanup), and a live delivery racing the acknowledgement leaves exactly one outcome.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class LostSequenceIT {
    static final String SOURCE = "payment:checkout";
    static final String TOPIC = "t.apply";
    static final Duration GRACE = Duration.ofSeconds(30);
    static final Duration MIN_GAP_AGE = Duration.ofMinutes(15);
    final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.6-alpine"));
    final AtomicLong clock = new AtomicLong();
    final List<String> effects = Collections.synchronizedList(new ArrayList<>());
    JdbcTemplate db;
    TransactionTemplate tx;
    MessagingRepository repository;
    MessageReceiptService receipts;
    StreamParkingService parking;
    MessageDeliveryService delivery;
    LostSequenceService lost;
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
        parking =
                new StreamParkingService(
                        new ParkedMessageRepository(db),
                        repository,
                        receipts,
                        tx,
                        () -> List.of(handler()),
                        GRACE,
                        clock::get);
        delivery = new MessageDeliveryService(receipts, parking);
        lost = new LostSequenceService(new LostSequenceRepository(db), repository, tx, MIN_GAP_AGE);
    }

    @AfterAll
    void stop() {
        postgres.stop();
    }

    @BeforeEach
    void empty() {
        db.execute(
                "TRUNCATE messaging.outbox, messaging.receipt, messaging.stream_position, messaging.quarantine,"
                        + " messaging.parked_message, messaging.lost_sequence");
        effects.clear();
        clock.set(0);
    }

    @Test
    void acknowledgedLossLetsTheParkedSuccessorsDrainInOrder() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 3);
        park(checkout, 4);
        ageParked(checkout);
        request(checkout, 2, TOPIC);

        assertThat(lost.acknowledgeRequested(10)).isEqualTo(1);
        assertThat(sequence(checkout)).isEqualTo(2);
        assertThat(parking.drain(10)).isEqualTo(2);

        assertThat(effects).containsExactly(checkout + ":1", checkout + ":3", checkout + ":4");
        assertThat(sequence(checkout)).isEqualTo(4);
        assertThat(parkedCount()).isZero();
        assertThat(db.queryForObject(
                        "SELECT acknowledged_at IS NOT NULL AND refusal IS NULL FROM messaging.lost_sequence",
                        Boolean.class))
                .isTrue();
        assertThat(lost.diagnostics()).containsEntry("acknowledged_lost", 1L).containsEntry("lost_requests_pending", 0L);
    }

    @Test
    void positionNotJustBelowTheSequenceIsRefused() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 4);
        ageParked(checkout);
        request(checkout, 3, TOPIC);
        assertRefused(checkout, "Stream waits for sequence 2, not 3");

        UUID applied = UUID.randomUUID();
        deliver(applied, 1);
        deliver(applied, 2);
        request(applied, 2, TOPIC);
        assertRefused(applied, "Sequence 2 is already applied (position 2)");
    }

    @Test
    void sequenceWithoutAParkedSuccessorIsRefused() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        request(checkout, 2, TOPIC);
        assertRefused(checkout, "No parked message waits behind sequence 2");
    }

    @Test
    void sequenceThatIsItselfParkedIsRefused() {
        UUID checkout = UUID.randomUUID();
        park(checkout, 2);
        deliver(checkout, 1);
        ageParked(checkout);
        request(checkout, 2, TOPIC);
        assertRefused(checkout, "Sequence 2 is parked, not lost: it will drain");
        assertThat(parking.drain(10)).isEqualTo(1);
        assertThat(sequence(checkout)).isEqualTo(2);
    }

    @Test
    void gapYoungerThanTheMinimumAgeIsRefusedAndCanBeRequestedAgainLater() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 3);
        request(checkout, 2, TOPIC);
        assertRefused(checkout, "Gap is younger than PT15M: the message may still be late");

        ageParked(checkout);
        request(checkout, 2, TOPIC);
        assertThat(lost.acknowledgeRequested(10)).isEqualTo(1);
        assertThat(parking.drain(10)).isEqualTo(1);
        assertThat(sequence(checkout)).isEqualTo(3);
    }

    @Test
    void unresolvedQuarantineThatMayBeTheMissingMessageIsRefused() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 3);
        ageParked(checkout);
        quarantine(TOPIC, 900, checkout.toString());
        request(checkout, 2, TOPIC);
        assertRefused(checkout, "An unresolved quarantine row on t.apply may be sequence 2: replay or resolve it first");

        db.update("UPDATE messaging.quarantine SET record_key=NULL");
        request(checkout, 2, TOPIC);
        assertRefused(checkout, "An unresolved quarantine row on t.apply may be sequence 2: replay or resolve it first");

        db.update("UPDATE messaging.quarantine SET resolved_at=clock_timestamp(),resolution='DISCARDED'");
        quarantine(TOPIC, 901, UUID.randomUUID().toString());
        quarantine("t.other", 902, checkout.toString());
        request(checkout, 2, TOPIC);
        assertThat(lost.acknowledgeRequested(10)).as("other aggregates and topics do not block").isEqualTo(1);
    }

    @Test
    void requestNamingAnotherTopicIsRefused() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 3);
        ageParked(checkout);
        request(checkout, 2, "t.elsewhere");
        assertRefused(checkout, "Parked messages arrive on t.apply, not t.elsewhere");
    }

    @Test
    void lateCopyOfAnAcknowledgedSequenceIsQuarantinedAsLost() {
        UUID checkout = acknowledgedGapAtTwo();
        deliver(checkout, 2);
        assertThat(quarantineReasons()).containsExactly("Sequence was acknowledged lost");
        assertThat(effects).containsExactly(checkout + ":1", checkout + ":3");
    }

    @Test
    void lateCopyOfAnAcknowledgedSequenceIsStillQuarantinedAfterReceiptCleanup() {
        UUID checkout = acknowledgedGapAtTwo();
        // Receipt cleanup has passed the stream: without the acknowledgement an unknown copy would be skipped as an
        // expired duplicate, silently.
        db.update("DELETE FROM messaging.receipt");
        db.update("UPDATE messaging.stream_position SET receipts_pruned_through=3 WHERE aggregate_id=?", checkout);
        deliver(checkout, 2);
        assertThat(quarantineReasons()).containsExactly("Sequence was acknowledged lost");
        assertThat(effects).containsExactly(checkout + ":1", checkout + ":3");
        assertThat(db.queryForObject(
                        "SELECT expired_duplicate_count FROM messaging.stream_position WHERE aggregate_id=?",
                        Long.class,
                        checkout))
                .isZero();
    }

    private UUID acknowledgedGapAtTwo() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 3);
        ageParked(checkout);
        request(checkout, 2, TOPIC);
        assertThat(lost.acknowledgeRequested(10)).isEqualTo(1);
        assertThat(parking.drain(10)).isEqualTo(1);
        return checkout;
    }

    @Test
    void liveDeliveryRacingTheAcknowledgementLeavesExactlyOneOutcome() throws Exception {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 3);
        ageParked(checkout);
        request(checkout, 2, TOPIC);
        var inEffect = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        UUID late = UUID.randomUUID();
        try (var pool = Executors.newFixedThreadPool(2)) {
            var live =
                    pool.submit(
                            () -> {
                                receipts.receive(body(late), late, SOURCE, checkout, 2, () -> {
                                    inEffect.countDown();
                                    await(release);
                                    effects.add(checkout + ":2");
                                });
                                return null;
                            });
            assertThat(inEffect.await(10, TimeUnit.SECONDS)).isTrue();
            var acknowledgement = pool.submit(() -> lost.acknowledgeRequested(10));
            Thread.sleep(300);
            assertThat(acknowledgement).as("the acknowledgement waits for the stream lock").isNotDone();
            release.countDown();
            live.get(30, TimeUnit.SECONDS);
            assertThat(acknowledgement.get(30, TimeUnit.SECONDS)).isZero();
        }
        assertThat(refusal(checkout)).isEqualTo("Sequence 2 is already applied (position 2)");
        assertThat(parking.drain(10)).isEqualTo(1);
        assertThat(effects).containsExactly(checkout + ":1", checkout + ":2", checkout + ":3");
    }

    @Test
    void acknowledgementBeforeTheLiveCopyQuarantinesTheCopy() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        park(checkout, 3);
        ageParked(checkout);
        request(checkout, 2, TOPIC);
        assertThat(lost.acknowledgeRequested(10)).isEqualTo(1);
        deliver(checkout, 2);
        assertThat(quarantineReasons()).containsExactly("Sequence was acknowledged lost");
        assertThat(sequence(checkout)).isEqualTo(2);
    }

    @Test
    void infrastructureFailurePostponesTheRequestBehindTheOthers() {
        UUID broken = UUID.randomUUID(), healthy = UUID.randomUUID();
        for (UUID checkout : List.of(broken, healthy)) {
            deliver(checkout, 1);
            park(checkout, 3);
        }
        db.update("UPDATE messaging.parked_message SET parked_at=clock_timestamp()-interval '1 hour'");
        request(broken, 2, TOPIC);
        request(healthy, 2, TOPIC);
        db.execute(
                "CREATE FUNCTION fail_lock() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'down';"
                        + " END $$");
        db.execute(
                "CREATE TRIGGER fail_broken BEFORE UPDATE ON messaging.stream_position FOR EACH ROW WHEN"
                        + " (OLD.aggregate_id='" + broken + "') EXECUTE FUNCTION fail_lock()");
        try {
            assertThat(lost.acknowledgeRequested(10)).as("the pass ends at the failure").isZero();
            assertThat(lost.acknowledgeRequested(10)).as("the healthy request goes first now").isEqualTo(1);
            assertThat(sequence(healthy)).isEqualTo(2);
            assertThat(db.queryForObject(
                            "SELECT acknowledged_at IS NULL AND refusal IS NULL FROM messaging.lost_sequence WHERE"
                                    + " aggregate_id=?",
                            Boolean.class,
                            broken))
                    .as("the failed request stays pending")
                    .isTrue();
        } finally {
            db.execute("DROP TRIGGER fail_broken ON messaging.stream_position");
            db.execute("DROP FUNCTION fail_lock()");
        }
        assertThat(lost.acknowledgeRequested(10)).isEqualTo(1);
        assertThat(sequence(broken)).isEqualTo(2);
    }

    @Test
    void schemaWithoutAcknowledgementsDecidesNothingAndNeverReportsALoss() {
        UUID checkout = UUID.randomUUID();
        deliver(checkout, 1);
        db.execute("ALTER TABLE messaging.lost_sequence RENAME TO lost_sequence_hidden");
        try {
            var reporting = new LostSequenceService(new LostSequenceRepository(db), repository, tx, MIN_GAP_AGE);
            assertThat(reporting.acknowledgeRequested(10)).isZero();
            assertThat(reporting.diagnostics()).isEmpty();
            var fresh = new MessagingRepository(db, List.of());
            assertThat(fresh.acknowledgedLost(SOURCE, checkout, 1)).isFalse();
        } finally {
            db.execute("ALTER TABLE messaging.lost_sequence_hidden RENAME TO lost_sequence");
        }
    }

    private void assertRefused(UUID aggregate, String reason) {
        assertThat(lost.acknowledgeRequested(10)).isZero();
        assertThat(refusal(aggregate)).isEqualTo(reason);
    }

    private String refusal(UUID aggregate) {
        return db.queryForObject(
                "SELECT refusal FROM messaging.lost_sequence WHERE aggregate_id=? AND acknowledged_at IS NULL",
                String.class,
                aggregate);
    }

    /** Files or re-files a request exactly as the operator script does. */
    private void request(UUID aggregate, long sequence, String topic) {
        db.update(
                """
                INSERT INTO messaging.lost_sequence(producer,aggregate_id,sequence,topic,note) VALUES (?,?,?,?,'test')
                ON CONFLICT (producer,aggregate_id,sequence) DO UPDATE SET topic=EXCLUDED.topic,note=EXCLUDED.note,
                  requested_at=clock_timestamp(),refusal=NULL WHERE messaging.lost_sequence.acknowledged_at IS NULL
                """,
                SOURCE,
                aggregate,
                sequence,
                topic);
    }

    private void quarantine(String topic, long offset, String key) {
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason) VALUES"
                        + " (?,0,?,?,'x'::bytea,'fixture')",
                topic,
                offset,
                key);
    }

    private List<String> quarantineReasons() {
        return db.queryForList("SELECT reason FROM messaging.quarantine ORDER BY created_at", String.class);
    }

    private void ageParked(UUID aggregate) {
        db.update(
                "UPDATE messaging.parked_message SET parked_at=clock_timestamp()-interval '16 minutes' WHERE"
                        + " aggregate_id=?",
                aggregate);
    }

    private UUID deliver(UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        send(record(aggregate, sequence, id));
        return id;
    }

    private void park(UUID aggregate, long sequence) {
        var record = record(aggregate, sequence, UUID.randomUUID());
        try {
            send(record);
        } catch (SequenceGapException waiting) {
            clock.addAndGet(GRACE.toNanos());
            send(record);
        }
    }

    private ConsumerRecord<String, byte[]> record(UUID aggregate, long sequence, UUID id) {
        return new ConsumerRecord<>(TOPIC, 0, offset++, aggregate + ":" + sequence + ":" + id, body(id));
    }

    private void send(ConsumerRecord<String, byte[]> record) {
        delivery.deliver(record, () -> apply(record.key(), record.value()));
    }

    private QuarantineReplayHandler handler() {
        return new QuarantineReplayHandler() {
            @Override
            public boolean supports(String topic) {
                return topic.startsWith("t.");
            }

            @Override
            public void replay(String topic, String key, byte[] raw) {
                apply(key, raw);
            }
        };
    }

    private void apply(String key, byte[] raw) {
        String[] parts = key.split(":");
        receipts.receive(
                raw,
                UUID.fromString(parts[2]),
                SOURCE,
                UUID.fromString(parts[0]),
                Long.parseLong(parts[1]),
                () -> effects.add(parts[0] + ":" + parts[1]));
    }

    private int parkedCount() {
        return db.queryForObject("SELECT count(*) FROM messaging.parked_message WHERE state='PARKED'", Integer.class);
    }

    private long sequence(UUID aggregate) {
        var rows =
                db.queryForList(
                        "SELECT sequence FROM messaging.stream_position WHERE aggregate_id=?", Long.class, aggregate);
        return rows.isEmpty() ? 0 : rows.getFirst();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static byte[] body(UUID id) {
        return ("message " + id).getBytes(StandardCharsets.UTF_8);
    }
}
