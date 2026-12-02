package com.danven.payment;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.QuarantineReplayService;
import com.danven.payment.messaging.MessageHandler;
import com.danven.payment.messaging.MessagingService;
import com.danven.payment.messaging.PaymentFactContracts;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.*;

/**
 * Payment as an isolated Kafka participant: real broker and database, recovery worker disabled so provider
 * observations are applied deterministically. Booking is simulated by raw producer/consumer clients.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "messaging.security-protocol=PLAINTEXT",
            "messaging.session-timeout-ms=6000",
            "messaging.heartbeat-interval-ms=1000",
            "messaging.relay-delay-ms=50",
            "payment.worker.enabled=false",
            // Fixed so the test does not depend on a BOOKING_PAYMENT_TOKEN set in the environment (CI sets one).
            "payment.booking-token=booking-payment-local",
            // Replay is driven directly by the test, not the 5-second worker.
            "messaging.replay.initial-delay=PT1H"
        })
@TestMethodOrder(MethodOrderer.MethodName.class)
class PaymentMessagingIT {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.2");
    static final String GROUP = "payment-workflows-v1";

    static {
        postgres.start();
        kafka.start();
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                            new NewTopic(COMMAND_TOPIC, 3, (short) 1),
                            new NewTopic(RESULT_TOPIC, 3, (short) 1),
                            new NewTopic("messaging.quarantine.v1", 3, (short) 1),
                            new NewTopic(PaymentFactContracts.TOPIC, 3, (short) 1)
                                    .configs(Map.of("cleanup.policy", "delete", "retention.ms", "-1", "retention.bytes", "-1"))))
                    .all()
                    .get(30, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("messaging.bootstrap", kafka::getBootstrapServers);
    }

    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;
    @Autowired MessagingService messages;
    @Autowired MessageHandler handler;
    @Autowired PaymentService payments;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Autowired QuarantineReplayService replays;
    @LocalServerPort int port;

    KafkaProducer<String, byte[]> producer;
    KafkaConsumer<String, byte[]> results;
    final List<Message> received = new CopyOnWriteArrayList<>();
    final Map<UUID, Long> sequences = new ConcurrentHashMap<>();

    @BeforeEach
    void clients() {
        producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", kafka.getBootstrapServers(), "acks", "all"),
                new StringSerializer(),
                new ByteArraySerializer());
        results = new KafkaConsumer<>(
                Map.of("bootstrap.servers", kafka.getBootstrapServers(), "enable.auto.commit", false),
                new StringDeserializer(),
                new ByteArrayDeserializer());
        var partitions = List.of(
                new TopicPartition(RESULT_TOPIC, 0), new TopicPartition(RESULT_TOPIC, 1), new TopicPartition(RESULT_TOPIC, 2));
        results.assign(partitions);
        results.seekToBeginning(partitions);
    }

    @AfterEach
    void close() {
        producer.close();
        results.close();
    }

    @Test
    void a_acceptedPaymentCommitsReceiptOutcomeAndResultTogether() throws Exception {
        UUID checkout = UUID.randomUUID(), operation = UUID.randomUUID();
        var record = send(requestPayment(checkout, operation, 12000, inMinutes(5), null));

        var accepted = awaitResult(checkout, "PaymentAccepted");
        assertThat(accepted.operationId()).isEqualTo(operation);
        assertThat(accepted.producer()).isEqualTo("payment");
        assertThat(accepted.sequence()).isEqualTo(1);
        assertThat(accepted.payload().outcome()).isEqualTo("ACCEPTED");
        assertThat(accepted.payload().payment().status()).isEqualTo("PENDING");
        assertThat(accepted.payload().payment().version()).isZero();
        UUID payment = accepted.payload().paymentId();
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isEqualTo(1);
        assertThat(db.queryForObject("SELECT outcome FROM payment.operation WHERE id=?", String.class, operation))
                .isEqualTo("ACCEPTED");
        await(() -> committed(record) > record.offset());
        // The HTTP adapter reads the same authoritative state.
        assertThat(http("GET", "/internal/v1/checkouts/" + checkout, null, null).body()).contains(payment.toString());
    }

    @Test
    void b_expiredNewPaymentIsDurablyRejectedWithoutProvisionalWrites() throws Exception {
        UUID checkout = UUID.randomUUID(), operation = UUID.randomUUID();
        var expired = Instant.now().minusSeconds(1);
        var record = send(requestPayment(checkout, operation, 500, expired, null));

        var rejected = awaitResult(checkout, "PaymentRejected");
        assertThat(rejected.payload().reason()).isEqualTo("DEADLINE_EXPIRED");
        assertThat(rejected.payload().payment()).isNull();
        await(() -> committed(record) > record.offset());
        assertThat(count("payment.checkout WHERE checkout_id=?", checkout)).isZero();
        assertThat(count("payment.command WHERE request_key=?", operation.toString())).isZero();
        assertThat(count("messaging.receipt WHERE message_id=?", rejected.causationId())).isEqualTo(1);

        // A retried command returns the saved rejection rather than re-deciding.
        send(requestPayment(checkout, operation, 500, expired, null));
        await(() -> results(checkout, "PaymentRejected").size() == 2);
        assertThat(count("payment.operation WHERE id=?", operation)).isEqualTo(1);
    }

    @Test
    void c_duplicateAfterDeadlineReturnsSavedAcceptance() throws Exception {
        UUID checkout = UUID.randomUUID(), operation = UUID.randomUUID();
        var deadline = Instant.now().plusSeconds(2);
        send(requestPayment(checkout, operation, 700, deadline, null));
        UUID payment = awaitResult(checkout, "PaymentAccepted").payload().paymentId();
        await(() -> Instant.now().isAfter(deadline.plusMillis(200)));

        send(requestPayment(checkout, operation, 700, deadline, null));
        await(() -> results(checkout, "PaymentAccepted").size() == 2);
        assertThat(results(checkout, "PaymentAccepted").getLast().payload().paymentId()).isEqualTo(payment);
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isEqualTo(1);
    }

    @Test
    void d_versionedStateChangesAndRefundAfterDeadline() throws Exception {
        UUID checkout = UUID.randomUUID();
        var deadline = Instant.now().plusSeconds(2);
        send(requestPayment(checkout, UUID.randomUUID(), 900, deadline, null));
        UUID payment = awaitResult(checkout, "PaymentAccepted").payload().paymentId();

        var pending = payments.work(payment);
        payments.apply(pending, null); // unchanged poll: backoff only
        payments.apply(pending, observation(payment, 900, "SUCCEEDED"));
        payments.apply(pending, observation(payment, 900, "DECLINED")); // stale snapshot: ignored
        assertThat(payments.view("booking", payment).status()).isEqualTo("SUCCEEDED");

        // Refund owed after the hold deadline is never rejected for lateness.
        await(() -> Instant.now().isAfter(deadline.plusMillis(200)));
        UUID refund = UUID.randomUUID();
        send(command("RequestRefund", checkout, refund, new Payload(checkout, null, payment, null, null, null, null, null, null)));
        var accepted = awaitResult(checkout, "RefundAccepted");
        assertThat(accepted.operationId()).isEqualTo(refund);
        assertThat(accepted.payload().payment().status()).isEqualTo("REFUND_PENDING");
        assertThat(accepted.payload().payment().refundId()).isNotNull();

        var refunding = payments.work(payment);
        payments.apply(refunding, observation(payment, 900, "REFUNDED"));
        payments.apply(refunding, observation(payment, 900, "REFUNDED")); // stale duplicate observation

        await(() -> results(checkout, "PaymentStateChanged").size() == 3);
        Thread.sleep(500);
        var states = results(checkout, "PaymentStateChanged");
        assertThat(states).hasSize(3);
        assertThat(states.stream().map(m -> m.payload().payment().version())).containsExactly(1L, 2L, 3L);
        assertThat(states.stream().map(m -> m.payload().payment().status()))
                .containsExactly("SUCCEEDED", "REFUND_PENDING", "REFUNDED");
        assertThat(db.queryForObject("SELECT version FROM payment.attempt WHERE id=?", Long.class, payment))
                .isEqualTo(3);
        var all = results(checkout, null);
        assertThat(all.stream().map(Message::sequence))
                .containsExactlyElementsOf(java.util.stream.LongStream.rangeClosed(1, all.size()).boxed().toList());

        // Creation and each stored version advance published one complete PaymentFact, keyed by payment, in order.
        var facts = facts(payment, 4);
        assertThat(facts.stream().map(PaymentFactContracts.Message::sequence)).containsExactly(1L, 2L, 3L, 4L);
        assertThat(facts.stream().map(f -> f.payload().status()))
                .containsExactly("PENDING", "SUCCEEDED", "REFUND_PENDING", "REFUNDED");
        assertThat(facts.stream().map(f -> f.payload().paymentVersion())).containsExactly(0L, 1L, 2L, 3L);
        assertThat(facts.stream().map(f -> f.payload().capturedMinor())).containsExactly(0L, 900L, 900L, 900L);
        assertThat(facts.stream().map(f -> f.payload().refundedMinor())).containsExactly(0L, 0L, 0L, 900L);
        assertThat(facts.getFirst().payload().refundId()).isNull();
        assertThat(facts.getLast().payload().refundId()).isEqualTo(accepted.payload().payment().refundId());
        assertThat(facts).allSatisfy(f -> {
            assertThat(f.payload().checkoutId()).isEqualTo(checkout).isEqualTo(f.correlationId());
            assertThat(f.aggregateId()).isEqualTo(payment);
        });
    }

    /** Reads the payment's facts from Kafka, checking the record key is the payment ID. */
    List<PaymentFactContracts.Message> facts(UUID payment, int expected) throws Exception {
        try (var consumer = new KafkaConsumer<>(
                Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers(), "enable.auto.commit", false),
                new StringDeserializer(),
                new ByteArrayDeserializer())) {
            var partitions = java.util.stream.IntStream.range(0, 3)
                    .mapToObj(i -> new TopicPartition(PaymentFactContracts.TOPIC, i)).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var found = new ArrayList<PaymentFactContracts.Message>();
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (found.size() < expected && System.nanoTime() < limit) {
                for (var r : consumer.poll(Duration.ofMillis(200))) {
                    if (r.key().equals(payment.toString())) {
                        found.add(json.readValue(r.value(), PaymentFactContracts.Message.class));
                    }
                }
            }
            return found;
        }
    }

    @Test
    void e_attentionAdvancesVersionAndIsVisible() throws Exception {
        UUID checkout = UUID.randomUUID();
        send(requestPayment(checkout, UUID.randomUUID(), 300, inMinutes(5), null));
        UUID payment = awaitResult(checkout, "PaymentAccepted").payload().paymentId();
        payments.apply(payments.work(payment), observation(payment, 301, "SUCCEEDED")); // amount mismatch

        var state = awaitResult(checkout, "PaymentStateChanged").payload().payment();
        assertThat(state.status()).isEqualTo("PENDING");
        assertThat(state.version()).isEqualTo(1);
        assertThat(state.actionRequired()).isTrue();
        assertThat(state.attentionReason()).isEqualTo("Provider purchase binding mismatch");
    }

    @Test
    void f_successorRequiresConfirmedDecline() throws Exception {
        UUID checkout = UUID.randomUUID();
        var deadline = inMinutes(5);
        send(requestPayment(checkout, UUID.randomUUID(), 400, deadline, null));
        UUID first = awaitResult(checkout, "PaymentAccepted").payload().paymentId();

        send(requestPayment(checkout, UUID.randomUUID(), 400, deadline, first));
        assertThat(awaitResult(checkout, "PaymentRejected").payload().reason()).isEqualTo("PREDECESSOR_NOT_DECLINED");

        payments.apply(payments.work(first), observation(first, 400, "DECLINED"));
        send(requestPayment(checkout, UUID.randomUUID(), 400, deadline, first));
        await(() -> results(checkout, "PaymentAccepted").size() == 2);
        var successor = results(checkout, "PaymentAccepted").getLast().payload().payment();
        assertThat(successor.previousPaymentId()).isEqualTo(first);
        assertThat(successor.paymentId()).isNotEqualTo(first);

        // Refund of a payment that never succeeded is a durable rejection, not a retry.
        send(command("RequestRefund", checkout, UUID.randomUUID(), new Payload(checkout, null, first, null, null, null, null, null, null)));
        assertThat(awaitResult(checkout, "RefundRejected").payload().reason()).isEqualTo("PAYMENT_NOT_REFUNDABLE");
    }

    @Test
    void g_statusQueriesAreReadOnly() throws Exception {
        UUID checkout = UUID.randomUUID(), accepted = UUID.randomUUID(), rejected = UUID.randomUUID();
        var deadline = inMinutes(5);
        send(requestPayment(checkout, accepted, 800, deadline, null));
        UUID payment = awaitResult(checkout, "PaymentAccepted").payload().paymentId();
        send(requestPayment(checkout, rejected, 800, deadline, UUID.randomUUID()));
        awaitResult(checkout, "PaymentRejected");
        // Work created by the retired HTTP driver before cutover is visible to status queries under the same key.
        UUID httpCheckout = UUID.randomUUID(), httpKey = UUID.randomUUID();
        legacyAttempt(httpCheckout, httpKey, 100, inMinutes(5));

        var before = financialRowCounts();
        UUID unknown = UUID.randomUUID();
        status(checkout, unknown);
        status(checkout, accepted);
        status(checkout, rejected);
        status(httpCheckout, httpKey);
        await(() -> results(checkout, "PaymentOperationStatus").size() == 3
                && results(httpCheckout, "PaymentOperationStatus").size() == 1);
        assertThat(financialRowCounts()).isEqualTo(before);

        var answers = new HashMap<UUID, Payload>();
        results(checkout, "PaymentOperationStatus").forEach(m -> answers.put(m.payload().targetOperationId(), m.payload()));
        assertThat(answers.get(unknown).outcome()).isEqualTo("UNKNOWN");
        assertThat(answers.get(unknown).reason()).isEqualTo("OPERATION_UNKNOWN");
        assertThat(answers.get(unknown).payment()).isNull();
        assertThat(answers.get(accepted).outcome()).isEqualTo("ACCEPTED");
        assertThat(answers.get(accepted).operationType()).isEqualTo("RequestPayment");
        assertThat(answers.get(accepted).payment().paymentId()).isEqualTo(payment);
        assertThat(answers.get(rejected).outcome()).isEqualTo("REJECTED");
        assertThat(answers.get(rejected).reason()).isEqualTo("UNKNOWN_PREDECESSOR");
        var http = results(httpCheckout, "PaymentOperationStatus").getFirst().payload();
        assertThat(http.outcome()).isEqualTo("ACCEPTED");
        assertThat(http.payment().checkoutId()).isEqualTo(httpCheckout);

        // A query must not read another checkout's operation through this stream.
        long quarantined = count("messaging.quarantine WHERE true");
        status(UUID.randomUUID(), accepted);
        await(() -> count("messaging.quarantine WHERE true") == quarantined + 1);
    }

    @Test
    void h_malformedAndConflictingCommandsAreQuarantinedAndTrafficContinues() throws Exception {
        long before = count("messaging.quarantine WHERE true");
        UUID poison = UUID.randomUUID();
        send(poison, "{not json".getBytes());
        UUID nested = UUID.randomUUID();
        send(nested, requestPayment(nested, UUID.randomUUID(), 100, inMinutes(5), null).replace("\"SGD\"", "\"USD\"").getBytes());
        UUID typed = UUID.randomUUID();
        send(typed, requestPayment(typed, UUID.randomUUID(), 100, inMinutes(5), null).replace(":100,", ":\"abc\",").getBytes());

        UUID checkout = UUID.randomUUID(), operation = UUID.randomUUID();
        var deadline = inMinutes(5);
        send(requestPayment(checkout, operation, 100, deadline, null));
        UUID payment = awaitResult(checkout, "PaymentAccepted").payload().paymentId();
        // Conflicting reuse of an operation ID never yields a second, contradictory outcome.
        send(requestPayment(checkout, operation, 999, deadline, null));
        await(() -> count("messaging.quarantine WHERE true") == before + 4);

        var reasons = db.queryForList(
                "SELECT reason FROM messaging.quarantine ORDER BY created_at DESC LIMIT 4", String.class);
        assertThat(reasons).contains("Invalid message JSON", "Invalid purchase binding", "Operation binding conflict");
        assertThat(count("payment.checkout WHERE checkout_id IN (?,?)", nested, typed)).isZero();
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isEqualTo(1);
        assertThat(db.queryForObject("SELECT payment_id FROM payment.operation WHERE id=?", UUID.class, operation))
                .isEqualTo(payment);
        assertThat(results(checkout, null)).hasSize(1);
        await(() -> count("messaging.outbox WHERE topic='messaging.quarantine.v1' AND published_at IS NOT NULL")
                >= 4);

        UUID healthy = UUID.randomUUID();
        send(requestPayment(healthy, UUID.randomUUID(), 100, inMinutes(5), null));
        awaitResult(healthy, "PaymentAccepted");
    }

    @Test
    void i_databaseOutageRetriesWithoutAdvancingTheOffset() throws Exception {
        UUID checkout = UUID.randomUUID();
        db.execute("ALTER TABLE payment.operation ADD CONSTRAINT injected_outage CHECK (checkout_id <> '" + checkout + "')");
        try {
            var record = send(requestPayment(checkout, UUID.randomUUID(), 100, inMinutes(5), null));
            Thread.sleep(3000);
            assertThat(committed(record)).isLessThanOrEqualTo(record.offset());
            assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isZero();
            assertThat(results(checkout, null)).isEmpty();
            UUID other = UUID.randomUUID();
            while (partition(other) == record.partition()) {
                other = UUID.randomUUID();
            }
            UUID healthy = other;
            send(requestPayment(healthy, UUID.randomUUID(), 100, inMinutes(5), null));
            awaitResult(healthy, "PaymentAccepted");
            db.execute("ALTER TABLE payment.operation DROP CONSTRAINT injected_outage");
            awaitResult(checkout, "PaymentAccepted");
            await(() -> committed(record) > record.offset());
        } finally {
            db.execute("ALTER TABLE payment.operation DROP CONSTRAINT IF EXISTS injected_outage");
        }
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isEqualTo(1);
        Thread.sleep(500);
        assertThat(results(checkout, null)).hasSize(1);
    }

    @Test
    void j_crashAfterDatabaseCommitBeforeOffsetAckReplaysHarmlessly() throws Exception {
        registry.stop();
        UUID checkout = UUID.randomUUID();
        String body = requestPayment(checkout, UUID.randomUUID(), 100, inMinutes(5), null);
        var record = send(checkout, body.getBytes());
        try (var raw = new KafkaConsumer<>(
                Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers(), "group.id", GROUP,
                        "enable.auto.commit", false),
                new StringDeserializer(),
                new ByteArrayDeserializer())) {
            var partition = new TopicPartition(record.topic(), record.partition());
            raw.assign(List.of(partition));
            raw.seek(partition, record.offset());
            var applied = new boolean[1];
            await(() -> {
                for (var incoming : raw.poll(Duration.ofMillis(100))) {
                    if (incoming.offset() == record.offset()) {
                        messages.receive(incoming.value(), incoming.key(), "booking", incoming.topic(), handler::apply);
                        applied[0] = true;
                    }
                }
                return applied[0];
            });
            // Closing without commitSync simulates a crash after the DB commit, before the offset bookmark.
        }
        assertThat(committed(record)).isLessThanOrEqualTo(record.offset());
        registry.start();
        await(() -> committed(record) > record.offset());
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isEqualTo(1);
        awaitResult(checkout, "PaymentAccepted");
        Thread.sleep(500);
        assertThat(results(checkout, null)).hasSize(1);
    }

    @Test
    void k_concurrentDuplicateDeliveriesApplyOnce() throws Exception {
        UUID checkout = UUID.randomUUID(), operation = UUID.randomUUID();
        byte[] raw = requestPayment(checkout, operation, 250, inMinutes(5), null).getBytes();
        var pool = Executors.newFixedThreadPool(4);
        try {
            var start = new CountDownLatch(1);
            var tasks = new ArrayList<Future<?>>();
            for (int i = 0; i < 4; i++) {
                tasks.add(pool.submit(() -> {
                    start.await();
                    messages.receive(raw, checkout.toString(), "booking", COMMAND_TOPIC, handler::apply);
                    return null;
                }));
            }
            start.countDown();
            for (var task : tasks) {
                task.get(20, TimeUnit.SECONDS);
            }

            // A migrated HTTP-era attempt and its later Kafka command (same operation ID) converge on one attempt.
            UUID shared = UUID.randomUUID(), other = UUID.randomUUID();
            var deadline = inMinutes(5);
            UUID legacy = legacyAttempt(other, shared, 250, deadline);
            send(requestPayment(other, shared, 250, deadline, null));
            assertThat(awaitResult(other, "PaymentAccepted").payload().paymentId()).isEqualTo(legacy);
            assertThat(count("payment.attempt WHERE checkout_id=?", other)).isEqualTo(1);
            assertThat(db.queryForObject("SELECT payment_id FROM payment.operation WHERE id=?", UUID.class, shared))
                    .isEqualTo(legacy);
        } finally {
            pool.shutdownNow();
        }
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isEqualTo(1);
        assertThat(count("payment.operation WHERE id=?", operation)).isEqualTo(1);
        assertThat(count("messaging.outbox WHERE aggregate_id=? AND topic=?", checkout, RESULT_TOPIC)).isEqualTo(1);
    }

    @Test
    void l_stateChangeAndOutboxCommitAtomically() throws Exception {
        UUID checkout = UUID.randomUUID();
        send(requestPayment(checkout, UUID.randomUUID(), 150, inMinutes(5), null));
        UUID payment = awaitResult(checkout, "PaymentAccepted").payload().paymentId();
        var work = payments.work(payment);
        db.execute("ALTER TABLE messaging.outbox ADD CONSTRAINT injected_outbox CHECK (aggregate_id <> '" + checkout + "') NOT VALID");
        try {
            assertThatThrownBy(() -> payments.apply(work, observation(payment, 150, "SUCCEEDED")))
                    .isInstanceOf(org.springframework.dao.DataAccessException.class);
            assertThat(payments.view("booking", payment).status()).isEqualTo("PENDING");
            assertThat(payments.view("booking", payment).version()).isZero();
        } finally {
            db.execute("ALTER TABLE messaging.outbox DROP CONSTRAINT injected_outbox");
        }
        payments.apply(work, observation(payment, 150, "SUCCEEDED"));
        assertThat(payments.view("booking", payment).version()).isEqualTo(1);
        assertThat(count("messaging.outbox WHERE aggregate_id=? AND body LIKE '%PaymentStateChanged%'", checkout))
                .isEqualTo(1);
        // The rolled-back version change staged no fact: only the creation and the committed version have one.
        assertThat(count("messaging.outbox WHERE aggregate_id=? AND stream_type='payment-facts'", payment)).isEqualTo(2);
        assertThat(awaitResult(checkout, "PaymentStateChanged").payload().payment().status()).isEqualTo("SUCCEEDED");
    }

    @Test
    void m_retiredHttpCommandRoutesCannotMoveMoneyAndReadsStayAuthenticated() throws Exception {
        UUID checkout = UUID.randomUUID();
        send(requestPayment(checkout, UUID.randomUUID(), 175, inMinutes(5), null));
        UUID payment = awaitResult(checkout, "PaymentAccepted").payload().paymentId();
        String terms = "{\"amountMinor\":175,\"currency\":\"SGD\",\"holdDeadline\":\"" + inMinutes(5) + "\"}";
        assertThat(http("POST", "/internal/v1/checkouts/" + UUID.randomUUID() + "/attempts", UUID.randomUUID(), terms)
                        .statusCode())
                .isIn(404, 405);
        assertThat(http("POST", "/internal/v1/payments/" + payment + "/refunds", UUID.randomUUID(),
                                "{\"checkoutId\":\"" + checkout + "\"}")
                        .statusCode())
                .isIn(404, 405);
        assertThat(count("payment.refund WHERE payment_id=?", payment)).isZero();
        assertThat(http("GET", "/internal/v1/payments/" + payment, null, null).statusCode()).isEqualTo(200);
        assertThat(http("GET", "/internal/v1/checkouts/" + checkout, null, null).statusCode()).isEqualTo(200);
        var anonymous = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/internal/v1/payments/" + payment))
                        .build(),
                HttpResponse.BodyHandlers.discarding());
        assertThat(anonymous.statusCode()).isEqualTo(401);
    }

    /**
     * A quarantined RequestPayment whose Kafka record is gone, and a re-send of the same operation waiting behind it:
     * Replay applies the original, the re-send converges on the same attempt, and no second attempt is ever created.
     */
    @Test
    void n_replayedPaymentCommandConvergesOnOneAttemptByOperation() throws Exception {
        UUID checkout = UUID.randomUUID(), operation = UUID.randomUUID();
        var deadline = inMinutes(5);
        String original = requestPayment(checkout, operation, 900, deadline, null);
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason,"
                        + "replay_requested_at) VALUES (?,0,?,?,?,'Unsupported message',clock_timestamp())",
                COMMAND_TOPIC,
                2_000_000L + new Random().nextInt(1_000_000),
                checkout.toString(),
                original.getBytes());
        var resent = send(requestPayment(checkout, operation, 900, deadline, null));
        Thread.sleep(2000);
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).as("the re-send waits on sequence 1").isZero();

        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.REPLAYED);

        await(() -> committed(resent) > resent.offset() && results(checkout, "PaymentAccepted").size() == 2);
        var accepted = results(checkout, "PaymentAccepted");
        assertThat(accepted.get(1).payload().paymentId()).isEqualTo(accepted.get(0).payload().paymentId());
        assertThat(count("payment.attempt WHERE checkout_id=?", checkout)).isEqualTo(1);
        assertThat(count("payment.operation WHERE id=?", operation)).isEqualTo(1);
        assertThat(count("messaging.quarantine WHERE record_key=? AND resolution='REPLAYED'", checkout.toString()))
                .isEqualTo(1);
    }

    // ---- helpers ----

    /** Seeds an attempt and command binding exactly as the retired HTTP driver stored them before cutover. */
    UUID legacyAttempt(UUID checkout, UUID key, long amount, Instant deadline) {
        UUID payment = UUID.randomUUID();
        var terms = new PaymentService.AttemptInput(amount, "SGD", deadline, null);
        db.update("INSERT INTO payment.checkout(client_id,checkout_id,amount_minor,currency,hold_deadline)"
                + " VALUES ('booking',?,?,'SGD',?)", checkout, amount, java.sql.Timestamp.from(deadline));
        db.update("INSERT INTO payment.attempt(id,client_id,checkout_id) VALUES (?,'booking',?)", payment, checkout);
        db.update("UPDATE payment.checkout SET current_payment_id=? WHERE checkout_id=?", payment, checkout);
        db.update("INSERT INTO payment.command(client_id,operation,request_key,binding,payment_id)"
                        + " VALUES ('booking','ATTEMPT',?,?,?)",
                key.toString(), PaymentService.paymentBinding(checkout, terms), payment);
        return payment;
    }

    String requestPayment(UUID checkout, UUID operation, long amount, Instant deadline, UUID previous) {
        return command("RequestPayment", checkout, operation,
                new Payload(checkout, new Purchase(amount, "SGD", deadline, previous), null, null, null, null, null, null, null));
    }

    void status(UUID checkout, UUID target) throws Exception {
        send(command("GetPaymentOperationStatus", checkout, UUID.randomUUID(),
                new Payload(checkout, null, null, target, null, null, null, null, null)));
    }

    String command(String type, UUID checkout, UUID operation, Payload payload) {
        long sequence = sequences.merge(checkout, 1L, Long::sum);
        UUID id = UUID.randomUUID();
        return json.writeValueAsString(new Message(
                id, operation, type, 1, "booking", "checkout", checkout, sequence, checkout, id, Instant.now(), payload));
    }

    RecordMetadata send(String body) throws Exception {
        var message = json.readValue(body, Message.class);
        return send(message.aggregateId(), body.getBytes());
    }

    RecordMetadata send(UUID key, byte[] body) throws Exception {
        return producer.send(new ProducerRecord<>(COMMAND_TOPIC, key.toString(), body)).get(10, TimeUnit.SECONDS);
    }

    static Instant inMinutes(int minutes) {
        return Instant.now().plus(minutes, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MILLIS);
    }

    static ProviderObservation observation(UUID payment, long amount, String status) {
        return new ProviderObservation(payment, amount, "SGD", status);
    }

    Message awaitResult(UUID checkout, String type) throws Exception {
        await(() -> !results(checkout, type).isEmpty());
        return results(checkout, type).getLast();
    }

    List<Message> results(UUID checkout, String type) {
        for (var record : results.poll(Duration.ofMillis(100))) {
            received.add(json.readValue(record.value(), Message.class));
        }
        return received.stream()
                .filter(m -> m.aggregateId().equals(checkout) && (type == null || m.type().equals(type)))
                .sorted(Comparator.comparingLong(Message::sequence))
                .toList();
    }

    static int partition(UUID key) {
        return org.apache.kafka.common.utils.Utils.toPositive(
                        org.apache.kafka.common.utils.Utils.murmur2(key.toString().getBytes()))
                % 3;
    }

    long committed(RecordMetadata record) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            var offset = admin.listConsumerGroupOffsets(GROUP)
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS)
                    .get(new TopicPartition(record.topic(), record.partition()));
            return offset == null ? -1 : offset.offset();
        }
    }

    long count(String fromWhere, Object... args) {
        return db.queryForObject("SELECT count(*) FROM " + fromWhere, Long.class, args);
    }

    List<Long> financialRowCounts() {
        return List.of(
                count("payment.checkout WHERE true"),
                count("payment.attempt WHERE true"),
                count("payment.command WHERE true"),
                count("payment.refund WHERE true"),
                count("payment.operation WHERE true"));
    }

    HttpResponse<String> http(String method, String path, UUID key, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Authorization", "Bearer booking-payment-local")
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (key != null) {
            request.header("Idempotency-Key", key.toString());
        }
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    static void await(Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            if (condition.call()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Condition not reached within 30 seconds");
    }
}
