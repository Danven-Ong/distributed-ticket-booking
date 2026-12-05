package com.danven.messaging;

import static org.assertj.core.api.Assertions.*;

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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Retention against real PostgreSQL: which rows cleanup may delete, the pruned-through watermark, and how a duplicate
 * that outlived its receipt is classified. Rows are aged with SQL instead of waiting.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MessagingMaintenanceIT {
    static final String SOURCE = "inventory:hold";
    final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.6-alpine"));
    JdbcTemplate db;
    TransactionTemplate tx;
    OutboxService outbox;
    MessageReceiptService receipts;
    MessagingMaintenanceRepository maintenance;
    MessagingCleanupService cleanup;

    @BeforeAll
    void start() throws Exception {
        postgres.start();
        var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        try (var connection = source.getConnection()) {
            ScriptUtils.executeSqlScript(connection, new ClassPathResource("messaging-schema.sql"));
        }
        db = new JdbcTemplate(source);
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        var repository = new MessagingRepository(db, List.of());
        outbox = new OutboxService(repository, tx);
        receipts = new MessageReceiptService(repository, tx, new ObjectMapper());
        maintenance = new MessagingMaintenanceRepository(db);
        cleanup = new MessagingCleanupService(maintenance, new ParkedMessageRepository(db), tx, settings(true, 500));
    }

    @AfterAll
    void stop() {
        postgres.stop();
    }

    @BeforeEach
    void empty() {
        db.execute(
                "TRUNCATE messaging.outbox, messaging.outgoing_sequence, messaging.receipt, messaging.stream_position,"
                        + " messaging.quarantine");
    }

    @Test
    void onlyPublishedOutboxRowsOlderThanTheWindowArePruned() {
        UUID aggregate = UUID.randomUUID();
        UUID old = stage(aggregate, 1), recent = stage(aggregate, 2), pending = stage(aggregate, 3);
        UUID leased = stage(UUID.randomUUID(), 1);
        db.update("UPDATE messaging.outbox SET published_at=clock_timestamp()-interval '9 days' WHERE id=?", old);
        db.update("UPDATE messaging.outbox SET published_at=clock_timestamp()-interval '7 days' WHERE id=?", recent);
        db.update(
                "UPDATE messaging.outbox SET created_at=clock_timestamp()-interval '30 days',lease_id=?,"
                        + "lease_until=clock_timestamp()+interval '30 seconds' WHERE id IN (?,?)",
                UUID.randomUUID(),
                pending,
                leased);

        assertThat(cleanup.run().outbox()).isEqualTo(1);

        assertThat(db.queryForList("SELECT id FROM messaging.outbox", UUID.class))
                .containsExactlyInAnyOrder(recent, pending, leased);
        assertThat(db.queryForObject(
                        "SELECT sequence FROM messaging.outgoing_sequence WHERE aggregate_id=?", Long.class, aggregate))
                .as("outgoing sequences are never pruned")
                .isEqualTo(3L);
    }

    @Test
    void receiptPruningAdvancesTheWatermarkAndNeverTouchesLegacyReceiptsOrStreamPositions() {
        UUID aggregate = UUID.randomUUID();
        UUID first = apply(aggregate, 1), second = apply(aggregate, 2), third = apply(aggregate, 3);
        UUID legacy = legacyReceipt();
        age("receipt", "processed_at", "16 days", first, second);
        age("receipt", "processed_at", "14 days", third);

        assertThat(cleanup.run().receipts()).isEqualTo(2);

        assertThat(db.queryForList("SELECT message_id FROM messaging.receipt", UUID.class))
                .containsExactlyInAnyOrder(third, legacy);
        assertThat(position(aggregate)).isEqualTo(new StreamPosition(3, 2, 0));
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.stream_position", Long.class)).isEqualTo(1L);
    }

    @Test
    void duplicateThatOutlivedItsReceiptIsSkippedAndCountedNotQuarantined() {
        UUID aggregate = UUID.randomUUID();
        UUID first = apply(aggregate, 1);
        apply(aggregate, 2);
        age("receipt", "processed_at", "16 days", first);
        cleanup.run();
        var effects = new AtomicInteger();

        // A relay that paused past its lease re-sends the same message after any receipt window: no margin bounds it.
        receipts.receive(body(first), first, SOURCE, aggregate, 1, effects::incrementAndGet);

        assertThat(effects).as("the late copy never reapplies").hasValue(0);
        assertThat(db.queryForObject(
                        "SELECT expired_duplicate_count FROM messaging.stream_position WHERE aggregate_id=?",
                        Long.class,
                        aggregate))
                .isEqualTo(1L);
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.quarantine", Long.class)).isZero();
        assertThat(position(aggregate).sequence()).isEqualTo(2L);
    }

    @Test
    void differentMessageAtAnOldSequenceIsStillRejectedWhileTheOriginalReceiptIsRetained() {
        UUID aggregate = UUID.randomUUID();
        UUID first = apply(aggregate, 1);
        apply(aggregate, 2);
        apply(aggregate, 3);
        age("receipt", "processed_at", "16 days", first);
        cleanup.run();
        assertThat(position(aggregate).receiptsPrunedThrough()).isEqualTo(1L);

        assertThatThrownBy(() -> receipts.receive(bytes("other"), UUID.randomUUID(), SOURCE, aggregate, 2, () -> {}))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining("old stream sequence");

        // A receipt is inserted before its stream lock, so a later sequence can carry an earlier timestamp and the
        // watermark can pass a sequence whose receipt is still retained. The retained original still decides.
        db.update("UPDATE messaging.stream_position SET receipts_pruned_through=3 WHERE aggregate_id=?", aggregate);
        assertThatThrownBy(() -> receipts.receive(bytes("other"), UUID.randomUUID(), SOURCE, aggregate, 2, () -> {}))
                .isInstanceOf(InvalidMessageException.class);
    }

    @Test
    void acceptedTradeOffConflictingMessageAtAPrunedSequenceIsSkippedNotDetected() {
        UUID aggregate = UUID.randomUUID();
        UUID first = apply(aggregate, 1);
        apply(aggregate, 2);
        age("receipt", "processed_at", "16 days", first);
        cleanup.run();
        var effects = new AtomicInteger();

        receipts.receive(bytes("conflict"), UUID.randomUUID(), SOURCE, aggregate, 1, effects::incrementAndGet);

        assertThat(effects).hasValue(0);
        assertThat(db.queryForObject(
                        "SELECT expired_duplicate_count FROM messaging.stream_position WHERE aggregate_id=?",
                        Long.class,
                        aggregate))
                .as("visible as a count, not as quarantine: its original bytes are gone")
                .isEqualTo(1L);
    }

    @Test
    void cleanupRunsInBoundedBatches() {
        UUID aggregate = UUID.randomUUID();
        for (int i = 1; i <= 5; i++) {
            apply(aggregate, i);
        }
        db.update("UPDATE messaging.receipt SET processed_at=clock_timestamp()-interval '16 days'");
        var small = new MessagingCleanupService(maintenance, new ParkedMessageRepository(db), tx, settings(true, 2));

        assertThat(small.run().receipts()).isEqualTo(5);
        assertThat(position(aggregate).receiptsPrunedThrough()).isEqualTo(5L);
    }

    @Test
    void cleanupRacingReceiveOnOneStreamNeverMisclassifiesOrDeadlocks() throws Exception {
        UUID aggregate = UUID.randomUUID();
        int retained = 40;
        var ids = new UUID[retained + 1];
        for (int i = 1; i <= retained; i++) {
            ids[i] = apply(aggregate, i);
        }
        db.update("UPDATE messaging.receipt SET processed_at=clock_timestamp()-interval '16 days'");
        var racing = new MessagingCleanupService(maintenance, new ParkedMessageRepository(db), tx, settings(true, 3));
        var effects = new AtomicInteger();
        var pool = Executors.newFixedThreadPool(2);
        try {
            var start = new CountDownLatch(1);
            Future<?> cleaner =
                    pool.submit(
                            () -> {
                                await(start);
                                for (int i = 0; i < 20; i++) {
                                    racing.run();
                                }
                                return null;
                            });
            Future<?> consumer =
                    pool.submit(
                            () -> {
                                await(start);
                                for (int i = 1; i <= retained; i++) {
                                    receipts.receive(body(ids[i]), ids[i], SOURCE, aggregate, i, effects::incrementAndGet);
                                    UUID next = UUID.randomUUID();
                                    receipts.receive(
                                            body(next), next, SOURCE, aggregate, retained + i, effects::incrementAndGet);
                                }
                                return null;
                            });
            start.countDown();
            consumer.get(60, TimeUnit.SECONDS);
            cleaner.get(60, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(30, TimeUnit.SECONDS)).as("no thread outlives the test").isTrue();
        }
        assertThat(effects).as("every redelivery skipped, every new sequence applied once").hasValue(retained);
        assertThat(position(aggregate).sequence()).isEqualTo(2L * retained);
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.quarantine", Long.class)).isZero();
    }

    @Test
    void receiptCleanupFailsFastOnASchemaWithoutReceiptsAndRunsWhenDisabled() {
        db.execute("ALTER TABLE messaging.receipt RENAME TO receipt_hidden");
        try {
            assertThatThrownBy(() -> new MessagingCleanupService(maintenance, new ParkedMessageRepository(db), tx, settings(true, 500)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("no messaging.receipt table");
            UUID published = stage(UUID.randomUUID(), 1);
            db.update(
                    "UPDATE messaging.outbox SET published_at=clock_timestamp()-interval '9 days' WHERE id=?",
                    published);

            var reporting = new MessagingCleanupService(maintenance, new ParkedMessageRepository(db), tx, settings(false, 500));

            assertThat(reporting.run()).isEqualTo(new MessagingCleanupService.Result(1, 0, 0));
        } finally {
            db.execute("ALTER TABLE messaging.receipt_hidden RENAME TO receipt");
        }
    }

    @Test
    void receiptWindowShorterThanTheKafkaRecordLifeIsRejected() {
        assertThatThrownBy(
                        () ->
                                new MessagingCleanupService.Settings(
                                        Duration.ofDays(8),
                                        Duration.ofDays(14),
                                        true,
                                        Duration.ofDays(30),
                                        true,
                                        500,
                                        Duration.ofSeconds(2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("P15D");
    }

    @Test
    void resolvedQuarantineIsPrunedAfterItsWindowButUnresolvedAndReportingRowsAreKept() {
        quarantined("t", 1, "k", bytes("old resolved"), false);
        quarantined("t", 2, "k", bytes("recent resolved"), false);
        quarantined("t", 3, "k", bytes("old unresolved"), false);
        db.update(
                "UPDATE messaging.quarantine SET resolved_at=clock_timestamp()-interval '31 days',resolution='DISCARDED'"
                        + " WHERE offset_id=1");
        db.update(
                "UPDATE messaging.quarantine SET resolved_at=clock_timestamp()-interval '29 days',resolution='DISCARDED'"
                        + " WHERE offset_id=2");
        db.update("UPDATE messaging.quarantine SET created_at=clock_timestamp()-interval '90 days' WHERE offset_id=3");

        assertThat(new MessagingCleanupService(maintenance, new ParkedMessageRepository(db), tx, reportingSettings()).run().quarantine())
                .as("Reporting keeps resolved rows: a rebuild would re-quarantine a pruned poison fact as new")
                .isZero();
        assertThat(cleanup.run().quarantine()).isEqualTo(1);

        assertThat(db.queryForList("SELECT offset_id FROM messaging.quarantine ORDER BY offset_id", Long.class))
                .containsExactly(2L, 3L);
    }

    @Test
    void quarantiningCoordinatesAgainAfterTheirRowWasPrunedReusesTheDiagnosticIdentity() {
        receipts.quarantine("t", 0, 7, "k", bytes("poison"), "Unsupported message");
        db.update(
                "UPDATE messaging.quarantine SET resolved_at=clock_timestamp()-interval '31 days',"
                        + "resolution='DISCARDED'");
        cleanup.run();
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.quarantine", Long.class)).isZero();

        // A Reporting-style rebuild, or a reset group, reads the same record again.
        receipts.quarantine("t", 0, 7, "k", bytes("poison"), "Unsupported message");

        assertThat(db.queryForObject("SELECT count(*) FROM messaging.quarantine", Long.class)).isEqualTo(1L);
        assertThat(db.queryForObject(
                        "SELECT count(*) FROM messaging.outbox WHERE topic='messaging.quarantine.v1'", Long.class))
                .isEqualTo(1L);
    }

    @Test
    void replayAppliesTheStoredRecordOnceAndResolvesIt() {
        UUID aggregate = UUID.randomUUID(), id = UUID.randomUUID();
        var effects = new AtomicInteger();
        var replays = replays(effects);
        quarantined("t.apply", 10, key(aggregate, 1, id), body(id), true);

        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.REPLAYED);
        assertThat(replays.replayNext()).as("nothing else requested").isEmpty();

        assertThat(effects).hasValue(1);
        assertThat(position(aggregate).sequence()).isEqualTo(1L);
        assertThat(db.queryForMap(
                        "SELECT resolution,resolved_at IS NOT NULL resolved,replay_requested_at IS NULL cleared,"
                                + "replay_error FROM messaging.quarantine WHERE offset_id=10"))
                .containsEntry("resolution", "REPLAYED")
                .containsEntry("resolved", true)
                .containsEntry("cleared", true)
                .containsEntry("replay_error", null);

        // The same record quarantined again at other coordinates is an exact duplicate: resolved, never reapplied.
        quarantined("t.apply", 11, key(aggregate, 1, id), body(id), true);
        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.REPLAYED);
        assertThat(effects).hasValue(1);
    }

    @Test
    void replayRefusesAMissingPredecessorOrAStillInvalidRecordAndLeavesThemUnresolved() {
        UUID aggregate = UUID.randomUUID(), first = UUID.randomUUID(), third = UUID.randomUUID();
        var effects = new AtomicInteger();
        var replays = replays(effects);
        receipts.receive(body(first), first, SOURCE, aggregate, 1, effects::incrementAndGet);
        quarantined("t.apply", 20, key(aggregate, 3, third), body(third), true);
        quarantined("t.invalid", 21, "k", bytes("still bad"), true);
        quarantined("t.unknown", 22, "k", bytes("no handler"), true);

        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.PREDECESSOR_MISSING);
        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.INVALID);
        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.INVALID);
        assertThat(replays.replayNext()).isEmpty();

        assertThat(effects).hasValue(1);
        assertThat(position(aggregate).sequence()).isEqualTo(1L);
        assertThat(db.queryForList(
                        "SELECT offset_id||':'||replay_error FROM messaging.quarantine WHERE resolved_at IS NULL AND"
                                + " replay_requested_at IS NULL ORDER BY offset_id",
                        String.class))
                .containsExactly(
                        "20:predecessor missing; replay it first",
                        "21:still invalid",
                        "22:No single replay handler for topic t.unknown");
    }

    @Test
    void replayInfrastructureFailureKeepsTheRequestForTheNextRun() {
        var replays = replays(new AtomicInteger());
        quarantined("t.broken", 30, "k", bytes("fine"), true);

        assertThatThrownBy(replays::replayNext).isInstanceOf(IllegalStateException.class);

        assertThat(db.queryForMap(
                        "SELECT replay_requested_at IS NOT NULL requested,resolved_at IS NULL unresolved,replay_error"
                                + " FROM messaging.quarantine WHERE offset_id=30"))
                .containsEntry("requested", true)
                .containsEntry("unresolved", true)
                .containsEntry("replay_error", null);
    }

    @Test
    void replayThatKeepsFailingDoesNotBlockLaterRequests() {
        UUID aggregate = UUID.randomUUID(), id = UUID.randomUUID();
        var effects = new AtomicInteger();
        var replays = replays(effects);
        quarantined("t.broken", 40, "k", bytes("always fails"), true);
        quarantined("t.apply", 41, key(aggregate, 1, id), body(id), true);

        assertThatThrownBy(replays::replayNext).isInstanceOf(IllegalStateException.class);

        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.REPLAYED);
        assertThat(effects).hasValue(1);
        assertThat(db.queryForObject(
                        "SELECT replay_requested_at IS NOT NULL FROM messaging.quarantine WHERE offset_id=40",
                        Boolean.class))
                .as("the failing request is kept, behind the others")
                .isTrue();
    }

    @Test
    void replayOfAConflictWhoseOriginalReceiptExpiredIsRefusedNotReportedAsApplied() {
        UUID aggregate = UUID.randomUUID(), conflict = UUID.randomUUID();
        UUID first = apply(aggregate, 1);
        apply(aggregate, 2);
        age("receipt", "processed_at", "16 days", first);
        cleanup.run();
        var effects = new AtomicInteger();
        quarantined("t.apply", 50, key(aggregate, 1, conflict), body(conflict), true);

        assertThat(replays(effects).replayNext()).contains(QuarantineReplayService.Outcome.INVALID);

        assertThat(effects).hasValue(0);
        assertThat(db.queryForObject(
                        "SELECT resolved_at IS NULL AND replay_error LIKE '%receipt has expired%'"
                                + " FROM messaging.quarantine WHERE offset_id=50",
                        Boolean.class))
                .as("left for an operator, with the reason")
                .isTrue();
        assertThat(db.queryForObject(
                        "SELECT expired_duplicate_count FROM messaging.stream_position WHERE aggregate_id=?",
                        Long.class,
                        aggregate))
                .as("a refused replay leaves no trace on the stream")
                .isZero();
    }

    /**
     * Replays like a service listener: {@code t.apply} keys carry {@code aggregate:sequence:messageId} for the shared
     * receipt path, {@code t.invalid} still fails validation and {@code t.broken} fails like a database outage.
     */
    private QuarantineReplayService replays(AtomicInteger effects) {
        QuarantineReplayHandler handler =
                new QuarantineReplayHandler() {
                    @Override
                    public boolean supports(String topic) {
                        return topic.equals("t.apply") || topic.equals("t.invalid") || topic.equals("t.broken");
                    }

                    @Override
                    public void replay(String topic, String key, byte[] raw) {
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
                                        effects::incrementAndGet);
                            }
                        }
                    }
                };
        return new QuarantineReplayService(maintenance, tx, List.of(handler));
    }

    private void quarantined(String topic, long offset, String key, byte[] raw, boolean requested) {
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason,"
                        + "replay_requested_at) VALUES (?,0,?,?,?,'fixture',?)",
                topic,
                offset,
                key,
                raw,
                requested ? java.sql.Timestamp.from(java.time.Instant.now().minusSeconds(60 - offset)) : null);
    }

    private static String key(UUID aggregate, long sequence, UUID id) {
        return aggregate + ":" + sequence + ":" + id;
    }

    private static MessagingCleanupService.Settings settings(boolean receipts, int batch) {
        return new MessagingCleanupService.Settings(
                Duration.ofDays(8), Duration.ofDays(15), receipts, Duration.ofDays(30), receipts, batch,
                Duration.ofSeconds(5));
    }

    private static MessagingCleanupService.Settings reportingSettings() {
        return settings(false, 500);
    }

    private UUID apply(UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        receipts.receive(body(id), id, SOURCE, aggregate, sequence, () -> {});
        return id;
    }

    private UUID stage(UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        tx.executeWithoutResult(s -> outbox.enqueue(id, "occurrence", aggregate, sequence, "t", "{}"));
        tx.executeWithoutResult(s -> outbox.nextSequence("occurrence", aggregate));
        return id;
    }

    private void age(String table, String column, String interval, UUID... ids) {
        for (UUID id : ids) {
            db.update(
                    "UPDATE messaging." + table + " SET " + column + "=clock_timestamp()-interval '" + interval
                            + "' WHERE message_id=?",
                    id);
        }
    }

    private StreamPosition position(UUID aggregate) {
        return db.queryForObject(
                "SELECT sequence,receipts_pruned_through,legacy_through FROM messaging.stream_position"
                        + " WHERE aggregate_id=?",
                (r, n) -> new StreamPosition(r.getLong(1), r.getLong(2), r.getLong(3)),
                aggregate);
    }

    /** A receipt as a pre-upgrade service wrote it, already old enough to prune if it were eligible. */
    private UUID legacyReceipt() {
        UUID id = UUID.randomUUID();
        db.execute("ALTER TABLE messaging.receipt DROP CONSTRAINT receipt_stream_required");
        try {
            db.update(
                    "INSERT INTO messaging.receipt(message_id,body_hash,processed_at) VALUES"
                            + " (?,'legacy',clock_timestamp()-interval '16 days')",
                    id);
        } finally {
            db.execute(
                    "ALTER TABLE messaging.receipt ADD CONSTRAINT receipt_stream_required CHECK (producer IS NOT NULL)"
                            + " NOT VALID");
        }
        return id;
    }

    private static byte[] body(UUID id) {
        return bytes("message " + id);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
