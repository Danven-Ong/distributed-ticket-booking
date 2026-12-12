package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * A7: Kafka deletes a payment result while Booking is stopped. On restart Booking refuses that partition (nothing
 * skipped, overall health DOWN, readiness unaffected) and keeps the other partitions working. After the loss is
 * acknowledged by resetting the stopped group's partition to the log start, the partition is consumed again, and the
 * checkout whose result was lost waits visibly, its later results parked behind the missing sequence. The operator then
 * settles that stream (finding F1) one of two ways, as {@code messaging-quarantine.ps1} does: Resend, while Payment's
 * outbox still holds the published original, or AcknowledgeLost, once outbox cleanup has deleted it. Either way the
 * checkout confirms with one charge and nothing stays parked.
 */
@Tag("fast")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OffsetGuardIT {
    static final String RESULTS = "payment.results.v1";
    static final String GROUP = "booking-payments-v1";
    static final String SOURCE = "payment:checkout";
    ServiceStack stack;
    KafkaControl kafka;

    @BeforeAll
    void stack() throws Exception {
        stack = SharedStack.get();
        kafka = new KafkaControl(stack.kafka);
    }

    @Test
    void deletedResultIsRefusedThenResentFromPaymentsOutbox() throws Exception {
        var lost = loseResultAndResetPartition();
        // What messaging-quarantine.ps1 -Mode Resend does: every published row in the gap is marked unsent, and
        // Payment's relay sends the same bytes again.
        int marked =
                stack.db(Kind.PAYMENT)
                        .update(
                                "UPDATE messaging.outbox SET published_at=NULL,lease_id=NULL,lease_until=NULL WHERE"
                                        + " topic=? AND aggregate_id=? AND sequence BETWEEN ? AND ? AND published_at IS"
                                        + " NOT NULL",
                                RESULTS,
                                lost.checkout(),
                                lost.sequence(),
                                lost.lowestParked() - 1);
        assertThat(marked).isEqualTo(lost.lowestParked() - lost.sequence());
        settled(lost, "resent sequences " + lost.sequence() + ".." + (lost.lowestParked() - 1) + " from Payment's outbox");
    }

    @Test
    void deletedResultIsRefusedThenAcknowledgedLostAfterOutboxCleanup() throws Exception {
        var lost = loseResultAndResetPartition();
        // Outbox cleanup has deleted the originals: each loss is acknowledged in turn, as messaging-quarantine.ps1
        // -Mode AcknowledgeLost files it, and Booking's worker decides it under the stream lock.
        stack.db(Kind.PAYMENT)
                .update(
                        "DELETE FROM messaging.outbox WHERE topic=? AND aggregate_id=? AND sequence BETWEEN ? AND ?",
                        RESULTS,
                        lost.checkout(),
                        lost.sequence(),
                        lost.lowestParked() - 1);
        Waits.until(
                Duration.ofSeconds(10),
                "gap older than the stack's 2 s minimum age",
                () -> stack.db(Kind.BOOKING)
                        .queryForObject(
                                "SELECT min(parked_at)<clock_timestamp()-interval '3 seconds' FROM"
                                        + " messaging.parked_message WHERE aggregate_id=? AND state='PARKED'",
                                Boolean.class,
                                lost.checkout()));
        for (long sequence = lost.sequence(); sequence < lost.lowestParked(); sequence++) {
            long n = sequence;
            stack.db(Kind.BOOKING)
                    .update(
                            "INSERT INTO messaging.lost_sequence(producer,aggregate_id,sequence,topic,note) VALUES"
                                    + " (?,?,?,?,'A7: deleted from Kafka unread and from the outbox')",
                            SOURCE,
                            lost.checkout(),
                            n,
                            RESULTS);
            Waits.until(
                    Duration.ofSeconds(30),
                    "sequence " + n + " decided",
                    () -> stack.db(Kind.BOOKING)
                            .queryForObject(
                                    "SELECT acknowledged_at IS NOT NULL OR refusal IS NOT NULL FROM"
                                            + " messaging.lost_sequence WHERE aggregate_id=? AND sequence=?",
                                    Boolean.class,
                                    lost.checkout(),
                                    n));
            assertThat(stack.db(Kind.BOOKING)
                            .queryForObject(
                                    "SELECT COALESCE(refusal,'acknowledged') FROM messaging.lost_sequence WHERE"
                                            + " aggregate_id=? AND sequence=?",
                                    String.class,
                                    lost.checkout(),
                                    n))
                    .isEqualTo("acknowledged");
        }
        settled(lost, "acknowledged sequences " + lost.sequence() + ".." + (lost.lowestParked() - 1)
                + " lost after outbox cleanup, one request each");
    }

    /**
     * A checkout whose payment result Kafka deleted unread, after the partition was reset and its later results parked.
     *
     * @param checkout the checkout
     * @param username its customer
     * @param sequence the first lost result's sequence in Booking's {@code payment:checkout} stream
     * @param lowestParked the lowest parked sequence: Kafka lost every result from {@code sequence} up to it
     * @param narrative what happened so far, for the acceptance log
     */
    record Lost(UUID checkout, String username, long sequence, long lowestParked, String narrative) {}

    private Lost loseResultAndResetPartition() throws Exception {
        stack.ensureRunning();
        UUID occurrence = stack.seedOccurrence(4);
        String username = stack.seedCustomers(1).getFirst();
        var customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(username);
        var seats = Journeys.seats(customer, occurrence).subList(0, 2);
        UUID hold = Journeys.id(Journeys.acceptedHold(customer, occurrence, seats, Duration.ofSeconds(30)));

        // Payment down: the command waits on Kafka. Booking down: the result Payment then publishes is never read.
        stack.kill(Kind.PAYMENT);
        UUID checkout = Journeys.id(customer.checkout(hold, Journeys.key()));
        Waits.until(
                Duration.ofSeconds(20),
                "payment command for " + checkout + " published",
                () -> !kafka.locate("payment.commands.v1", checkout.toString()).isEmpty());
        stack.kill(Kind.BOOKING);
        stack.service(Kind.PAYMENT).start(false);
        Waits.until(
                Duration.ofSeconds(60),
                "payment result for " + checkout + " published",
                () -> !kafka.locate(RESULTS, checkout.toString()).isEmpty());
        var result = kafka.locate(RESULTS, checkout.toString()).getFirst();
        int partition = result.partition();
        long saved = kafka.committed(GROUP, RESULTS).getOrDefault(partition, 0L);
        assertThat(saved).as("Booking had not read the result").isLessThanOrEqualTo(result.offset());
        long end = kafka.logEnd(RESULTS, partition);
        kafka.deleteBefore(RESULTS, partition, end);

        var bookingLog = restartBooking();
        Waits.until(
                Duration.ofSeconds(30),
                "partition " + partition + " refused",
                () -> Files.readString(bookingLog)
                        .contains("Kafka partition refused group=" + GROUP + " topic=" + RESULTS + " partition=" + partition));
        assertThat(health("/actuator/health")).as("overall health").isEqualTo(503);
        assertThat(health("/actuator/health/readiness")).as("readiness unaffected").isEqualTo(200);
        Thread.sleep(5000);
        assertThat(kafka.committed(GROUP, RESULTS).getOrDefault(partition, 0L))
                .as("the refused position is left as it was")
                .isEqualTo(saved);
        customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(username);
        assertThat(customer.checkout(checkout).get("status").asString())
                .as("nothing past the gap was applied")
                .isEqualTo("PAYMENT_PENDING");
        assertThat(otherPartitionsStillWork(partition)).isTrue();

        // What messaging-offsets.ps1 Reset -AcknowledgeLoss does, with the service stopped.
        stack.kill(Kind.BOOKING);
        kafka.awaitNoMembers(GROUP);
        long logStart = kafka.logStart(RESULTS, partition);
        try (var admin = kafka.admin()) {
            admin.alterConsumerGroupOffsets(
                            GROUP, Map.of(new TopicPartition(RESULTS, partition), new OffsetAndMetadata(logStart)))
                    .all()
                    .get(15, TimeUnit.SECONDS);
        }
        restartBooking();
        Waits.until(Duration.ofSeconds(20), "health UP", () -> health("/actuator/health") == 200);
        Waits.until(
                Duration.ofSeconds(30),
                "partition " + partition + " consumed again",
                () -> kafka.committed(GROUP, RESULTS).getOrDefault(partition, 0L) > logStart);
        // The lost result was sequence N of this checkout's payment-result stream. Payment's answers to Booking's
        // status queries are N+1, N+2...: they park behind the missing N, visibly, instead of applying out of order.
        Waits.until(Duration.ofSeconds(30), "later results for the lost checkout parked", () -> parked(checkout) > 0);
        customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(username);
        assertThat(customer.checkout(checkout).get("status").asString())
                .as("still pending: not skipped, not guessed")
                .isEqualTo("PAYMENT_PENDING");

        long sequence =
                stack.db(Kind.BOOKING)
                                .queryForObject(
                                        "SELECT sequence FROM messaging.stream_position WHERE producer=? AND aggregate_id=?",
                                        Long.class,
                                        SOURCE,
                                        checkout)
                        + 1;
        long lowest =
                stack.db(Kind.BOOKING)
                        .queryForObject(
                                "SELECT min(sequence) FROM messaging.parked_message WHERE aggregate_id=? AND state='PARKED'",
                                Long.class,
                                checkout);
        var outbox = new DatabaseOracle(stack).outbox(Kind.PAYMENT, RESULTS, checkout);
        var originals =
                outbox.stream()
                        .filter(row -> {
                            long n = ((Number) row.get("sequence")).longValue();
                            return n >= sequence && n < lowest && Boolean.TRUE.equals(row.get("published"));
                        })
                        .toList();
        assertThat(originals).as("Payment's outbox still holds every lost result").hasSize((int) (lowest - sequence));
        return new Lost(
                checkout,
                username,
                sequence,
                lowest,
                "partition " + partition + " refused after records " + saved + ".." + (end - 1)
                        + " were deleted; health DOWN, readiness UP, other partitions working; reset to " + logStart
                        + " resumed the partition; the lost checkout's later results parked behind sequences " + sequence
                        + ".." + (lowest - 1));
    }

    /** The parked results drain, the checkout confirms with one charge, and nothing is left parked. */
    private void settled(Lost lost, String repair) throws Exception {
        Waits.until(Duration.ofSeconds(60), "parked results drained", () -> parked(lost.checkout()) == 0);
        var customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(lost.username());
        assertThat(Journeys.awaitTerminal(customer, lost.checkout(), Duration.ofSeconds(60)).get("status").asString())
                .isEqualTo("CONFIRMED");
        assertThat(stack.db(Kind.PAYMENT)
                        .queryForObject(
                                "SELECT count(*) FROM payment.attempt WHERE checkout_id=?", Long.class, lost.checkout()))
                .as("one payment attempt")
                .isEqualTo(1);
        assertThat(new DatabaseOracle(stack).duplicates()).isEmpty();
        AcceptanceLog.line("A7", lost.narrative() + "; " + repair + ": parked results drained, checkout CONFIRMED,"
                + " one charge");
    }

    private long parked(UUID checkout) {
        return stack.db(Kind.BOOKING)
                .queryForObject(
                        "SELECT count(*) FROM messaging.parked_message WHERE aggregate_id=? AND state='PARKED'",
                        Long.class,
                        checkout);
    }

    /**
     * A purchase whose result lands on another partition still completes while one partition is refused. Each try
     * lands elsewhere two times in three, so twelve tries all hit the refused partition about once in 530,000 runs.
     */
    private boolean otherPartitionsStillWork(int refused) throws Exception {
        for (int attempt = 0; attempt < 12; attempt++) {
            UUID occurrence = stack.seedOccurrence(2);
            var customer =
                    new CustomerClient(stack.service(Kind.BOOKING).base()).login(stack.seedCustomers(1).getFirst());
            var seats = Journeys.seats(customer, occurrence);
            UUID hold = Journeys.id(Journeys.acceptedHold(customer, occurrence, seats, Duration.ofSeconds(30)));
            UUID checkout = Journeys.id(customer.checkout(hold, Journeys.key()));
            Waits.until(
                    Duration.ofSeconds(30),
                    "result for " + checkout,
                    () -> !kafka.locate(RESULTS, checkout.toString()).isEmpty());
            if (kafka.locate(RESULTS, checkout.toString()).getFirst().partition() != refused) {
                return Journeys.awaitTerminal(customer, checkout, Duration.ofSeconds(30))
                        .get("status")
                        .asString()
                        .equals("CONFIRMED");
            }
        }
        throw new AssertionError("Twelve checkouts in a row hashed to the refused partition");
    }

    private java.nio.file.Path restartBooking() throws Exception {
        stack.service(Kind.BOOKING).start(false);
        return stack.service(Kind.BOOKING).log();
    }

    private int health(String path) throws Exception {
        try (var http = HttpClient.newHttpClient()) {
            return http.send(
                            HttpRequest.newBuilder(URI.create(stack.service(Kind.BOOKING).base() + path))
                                    .timeout(Duration.ofSeconds(5))
                                    .build(),
                            HttpResponse.BodyHandlers.discarding())
                    .statusCode();
        }
    }
}
