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
 * acknowledged by resetting the stopped group's partition to the log start, the partition is consumed again; the
 * checkout whose result was lost stays visibly pending, its later results parked behind the missing sequence.
 */
@Tag("fast")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OffsetGuardIT {
    static final String RESULTS = "payment.results.v1";
    static final String GROUP = "booking-payments-v1";
    ServiceStack stack;
    KafkaControl kafka;

    @BeforeAll
    void stack() throws Exception {
        stack = SharedStack.get();
        kafka = new KafkaControl(stack.kafka);
    }

    @Test
    void deletedResultIsRefusedThenRecoveredAfterAcknowledgement() throws Exception {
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
        // No operator tool advances a stream past a lost sequence (finding F1, recorded in the evidence).
        Waits.until(
                Duration.ofSeconds(30),
                "later results for the lost checkout parked",
                () -> stack.db(Kind.BOOKING)
                                .queryForObject(
                                        "SELECT count(*) FROM messaging.parked_message WHERE aggregate_id=? AND"
                                                + " state='PARKED'",
                                        Long.class,
                                        checkout)
                        > 0);
        customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(username);
        assertThat(customer.checkout(checkout).get("status").asString())
                .as("still pending: not skipped, not guessed")
                .isEqualTo("PAYMENT_PENDING");
        assertThat(new DatabaseOracle(stack).duplicates()).isEmpty();
        AcceptanceLog.line("A7", "partition " + partition + " refused after records " + saved + ".." + (end - 1)
                + " were deleted; health DOWN, readiness UP, other partitions working; reset to " + logStart
                + " resumed the partition; the lost checkout's later results park (finding F1: no tool advances a"
                + " stream past a lost sequence)");
    }

    /** A purchase whose result lands on another partition still completes while one partition is refused. */
    private boolean otherPartitionsStillWork(int refused) throws Exception {
        for (int attempt = 0; attempt < 6; attempt++) {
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
        throw new AssertionError("Six checkouts in a row hashed to the refused partition");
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
