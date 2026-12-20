package com.danven.messaging;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.kafka.core.KafkaTemplate;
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

/** Outbox claim order, lease fencing, sequences, receipts and quarantine against real PostgreSQL. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MessagingRepositoryIT {
    static final String FACTS = "checkout-facts";
    final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.6-alpine"));
    JdbcTemplate db;
    TransactionTemplate tx;
    OutboxService outbox;
    MessageReceiptService receipts;

    @BeforeAll
    void start() throws Exception {
        postgres.start();
        var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        try (var connection = source.getConnection()) {
            ScriptUtils.executeSqlScript(connection, new ClassPathResource("messaging-schema.sql"));
        }
        db = new JdbcTemplate(source);
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        var repository = new MessagingRepository(db, List.of(FACTS));
        outbox = new OutboxService(repository, tx);
        receipts = new MessageReceiptService(repository, tx, new ObjectMapper());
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
    void sequencesAreContiguousPerStreamAndAggregate() {
        UUID a = UUID.randomUUID(), b = UUID.randomUUID();
        tx.executeWithoutResult(
                s -> {
                    assertThat(outbox.nextSequence("checkout", a)).isEqualTo(1);
                    assertThat(outbox.nextSequence("checkout", a)).isEqualTo(2);
                    assertThat(outbox.nextSequence(FACTS, a)).isEqualTo(1);
                    assertThat(outbox.nextSequence("checkout", b)).isEqualTo(1);
                });
        assertThat(tx.<Long>execute(s -> outbox.nextSequence("checkout", a))).isEqualTo(3L);
    }

    @Test
    void laterSequenceWaitsForItsStreamHeadAndDeferredStreamsWaitForCoordination() {
        UUID checkout = UUID.randomUUID();
        UUID fact = stage(FACTS, checkout, 1);
        UUID first = stage("checkout", checkout, 1);
        UUID second = stage("checkout", checkout, 2);

        var claimed = outbox.claim();
        assertThat(claimed.id()).as("coordination before an earlier-queued fact").isEqualTo(first);
        assertThat(outbox.claim().id()).as("other streams are not blocked").isEqualTo(fact);
        assertThat(outbox.claim()).as("sequence 2 waits until sequence 1 is published").isNull();

        outbox.published(claimed);
        assertThat(outbox.claim().id()).isEqualTo(second);
    }

    @Test
    void claimDoesNotReadTheWholeBacklog() {
        db.update(
                """
                INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body)
                SELECT gen_random_uuid(),s.stream,a.id,n,'t','{}'
                FROM (SELECT gen_random_uuid() AS id FROM generate_series(1,3000)) a,
                  (VALUES ('checkout'),(?)) s(stream), generate_series(1,2) n
                """,
                FACTS);
        db.execute("ANALYZE messaging.outbox");
        var repository = new MessagingRepository(db, List.of(FACTS));
        // Enough claims on one connection for PostgreSQL to switch to a reusable plan, as the relay's pool does.
        Long read = tx.execute(
                s -> {
                    for (int i = 0; i < 15; i++) {
                        assertThat(repository.claim(UUID.randomUUID()).topic()).isEqualTo("t");
                    }
                    return db.queryForObject(
                            "SELECT seq_tup_read+idx_tup_fetch FROM pg_stat_xact_user_tables"
                                    + " WHERE schemaname='messaging' AND relname='outbox'",
                            Long.class);
                });
        // About 200 a claim however long the backlog; reading all of it would take 180,000.
        assertThat(read).as("rows read for 15 claims with 12,000 waiting").isLessThan(6000);
    }

    @Test
    void deferredMessagesAreClaimedOldestFirstOnceNothingElseIsWaiting() {
        UUID older = stage(FACTS, UUID.randomUUID(), 1);
        UUID newer = stage(FACTS, UUID.randomUUID(), 1);
        UUID workflow = stage("checkout", UUID.randomUUID(), 1);
        assertThat(List.of(outbox.claim().id(), outbox.claim().id(), outbox.claim().id()))
                .containsExactly(workflow, older, newer);
        assertThat(outbox.claim()).isNull();
    }

    @Test
    void expiredLeaseIsReclaimedAndTheStaleWorkerCannotAcknowledgeIt() {
        UUID id = stage("checkout", UUID.randomUUID(), 1);
        var stale = outbox.claim();
        assertThat(outbox.claim()).as("an active lease excludes other relays").isNull();
        db.update("UPDATE messaging.outbox SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?", id);

        var replacement = outbox.claim();
        assertThat(replacement.lease()).isNotEqualTo(stale.lease());
        outbox.published(stale);
        assertThat(publishedAt(id)).as("stale lease is fenced").isNull();

        outbox.failed(replacement);
        assertThat(outbox.claim()).as("failed delivery is deferred, not dropped").isNull();
        outbox.published(replacement);
        assertThat(publishedAt(id)).isNotNull();
        assertThat(outbox.diagnostics().get("pending_count")).isEqualTo(0L);
    }

    @Test
    void duplicateIsSkippedAndReusedIdentityOrSequenceIsRejected() {
        UUID id = UUID.randomUUID(), aggregate = UUID.randomUUID();
        var effects = new AtomicInteger();
        byte[] raw = bytes("first");

        receipts.receive(raw, id, "booking:checkout", aggregate, 1, effects::incrementAndGet);
        receipts.receive(raw, id, "booking:checkout", aggregate, 1, effects::incrementAndGet);
        assertThat(effects).as("exact duplicate commits nothing").hasValue(1);

        assertThatThrownBy(
                        () -> receipts.receive(bytes("other"), id, "booking:checkout", aggregate, 1, effects::get))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining("different bytes");
        assertThatThrownBy(
                        () ->
                                receipts.receive(
                                        bytes("other"),
                                        UUID.randomUUID(),
                                        "booking:checkout",
                                        aggregate,
                                        1,
                                        effects::incrementAndGet))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining("old stream sequence");
        assertThat(effects).hasValue(1);
    }

    @Test
    void gapAndFailedEffectRollBackTheReceiptSoTheRetryCanApply() {
        UUID aggregate = UUID.randomUUID(), second = UUID.randomUUID(), first = UUID.randomUUID();
        var effects = new AtomicInteger();

        assertThatThrownBy(() -> receipts.receive(bytes("2"), second, "s", aggregate, 2, effects::incrementAndGet))
                .isInstanceOf(SequenceGapException.class);
        assertThatThrownBy(
                        () ->
                                receipts.receive(
                                        bytes("1"),
                                        first,
                                        "s",
                                        aggregate,
                                        1,
                                        () -> {
                                            throw new IllegalStateException("database down");
                                        }))
                .isInstanceOf(IllegalStateException.class);
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt", Long.class)).isZero();

        receipts.receive(bytes("1"), first, "s", aggregate, 1, effects::incrementAndGet);
        receipts.receive(bytes("2"), second, "s", aggregate, 2, effects::incrementAndGet);
        assertThat(effects).hasValue(2);
    }

    @Test
    void quarantineKeepsFirstRecordAndStagesOneDiagnostic() {
        receipts.quarantine("inventory.results.v1", 2, 40, "key-1", null, "x".repeat(300));
        receipts.quarantine("inventory.results.v1", 2, 40, "key-2", bytes("retry"), "second reason");

        assertThat(db.queryForObject("SELECT octet_length(raw_body) FROM messaging.quarantine", Integer.class))
                .isZero();
        assertThat(db.queryForObject("SELECT record_key FROM messaging.quarantine", String.class))
                .as("the key is kept so the record can be replayed")
                .isEqualTo("key-1");
        assertThat(db.queryForObject("SELECT length(reason) FROM messaging.quarantine", Integer.class))
                .isEqualTo(200);
        var diagnostic = outbox.claim();
        assertThat(diagnostic.topic()).isEqualTo("messaging.quarantine.v1");
        assertThat(diagnostic.body()).contains("\"offset\":40").contains("MessageQuarantined");
        assertThat(outbox.claim()).isNull();
        assertThat(outbox.diagnostics().get("quarantine_count")).isEqualTo(1L);
        assertThat(outbox.diagnostics().get("unresolved_quarantine_count")).isEqualTo(1L);
    }

    /**
     * Lease fencing protects the outbox row, not the broker: a relay that pauses past its lease can still send the
     * version it claimed after a successor sent newer ones. Fact consumers therefore keep the highest version, and
     * fact topics retain every version so a rebuild never depends on publication order.
     */
    @Test
    void relayPausedPastItsLeaseResendsAnOlderVersionAfterTheSuccessorPublishedNewerOnes() throws Exception {
        UUID checkout = UUID.randomUUID();
        UUID v1 = UUID.randomUUID(), v2 = UUID.randomUUID();
        tx.executeWithoutResult(
                s -> {
                    outbox.enqueue(v1, FACTS, checkout, 1, "booking.facts.v1", "v1");
                    outbox.enqueue(v2, FACTS, checkout, 2, "booking.facts.v1", "v2");
                });
        var sent = new CopyOnWriteArrayList<String>();
        var paused = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var stalled = recordingPublisher(sent, () -> {
            paused.countDown();
            await(resume);
        });
        var a = new OutboxRelayWorker(outbox, stalled, 16, Duration.ofMillis(250));
        var b = new OutboxRelayWorker(outbox, recordingPublisher(sent, () -> {}), 16, Duration.ofMillis(250));

        var first = Executors.newSingleThreadExecutor();
        try {
            Future<?> relayA = first.submit(a::relay);
            assertThat(paused.await(10, TimeUnit.SECONDS)).as("relay A holds v1 mid-send").isTrue();
            db.update("UPDATE messaging.outbox SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?", v1);

            b.relay();
            assertThat(sent).as("successor takes over v1, then publishes v2").containsExactly("v1", "v2");

            resume.countDown();
            relayA.get(10, TimeUnit.SECONDS);
        } finally {
            first.shutdownNow();
        }
        assertThat(sent).as("the paused relay's stale send lands last").containsExactly("v1", "v2", "v1");
        assertThat(db.queryForObject(
                        "SELECT count(*) FROM messaging.outbox WHERE published_at IS NOT NULL AND lease_id IS NULL",
                        Long.class))
                .as("both versions acknowledged once, by the lease holder")
                .isEqualTo(2L);
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, byte[]> recordingPublisher(List<String> sent, Runnable beforeSend) {
        KafkaTemplate<String, byte[]> publisher = mock(KafkaTemplate.class);
        when(publisher.send(any(ProducerRecord.class)))
                .thenAnswer(
                        call -> {
                            beforeSend.run();
                            ProducerRecord<String, byte[]> record = call.getArgument(0);
                            sent.add(new String(record.value(), StandardCharsets.UTF_8));
                            return CompletableFuture.completedFuture(null);
                        });
        return publisher;
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("test never released the paused relay");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private UUID stage(String stream, UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        tx.executeWithoutResult(s -> outbox.enqueue(id, stream, aggregate, sequence, "t", "{}"));
        return id;
    }

    private Object publishedAt(UUID id) {
        return db.queryForObject("SELECT published_at FROM messaging.outbox WHERE id=?", Object.class, id);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
