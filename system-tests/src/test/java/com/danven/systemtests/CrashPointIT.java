package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * A1: a process crash at each messaging boundary, on Booking -> Inventory hold commands and Booking -> Payment payment
 * commands. The crashed service halts with 137, restarts with the same configuration, and the purchase converges
 * within 60 seconds of the restart with no duplicate effect.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CrashPointIT {
    static final String HOLDS = "inventory.commands.v1";
    static final String PAYMENTS = "payment.commands.v1";
    static final Duration CONVERGE = Duration.ofSeconds(60);
    ServiceStack stack;
    DatabaseOracle oracle;

    @BeforeAll
    void stack() throws Exception {
        stack = SharedStack.get();
        oracle = new DatabaseOracle(stack);
    }

    /** CI: each point once, alternating flows. */
    static Stream<Arguments> eachPoint() {
        return Stream.of(
                Arguments.of("outbox.before-commit", HOLDS),
                Arguments.of("outbox.after-commit", PAYMENTS),
                Arguments.of("relay.after-send", HOLDS),
                Arguments.of("receipt.after-commit", PAYMENTS));
    }

    /** Acceptance: every point on both flows. */
    static Stream<Arguments> everyPointOnBothFlows() {
        return Stream.of("outbox.before-commit", "outbox.after-commit", "relay.after-send", "receipt.after-commit")
                .flatMap(point -> Stream.of(Arguments.of(point, HOLDS), Arguments.of(point, PAYMENTS)));
    }

    @Tag("fast")
    @ParameterizedTest(name = "{0} on {1}")
    @MethodSource("eachPoint")
    void crashConverges(String point, String topic) throws Exception {
        run(point, topic);
    }

    @Tag("acceptance")
    @ParameterizedTest(name = "{0} on {1}")
    @MethodSource("everyPointOnBothFlows")
    void everyCrashConverges(String point, String topic) throws Exception {
        run(point, topic);
    }

    void run(String point, String topic) throws Exception {
        Kind crashed =
                point.equals("receipt.after-commit") ? (topic.equals(HOLDS) ? Kind.INVENTORY : Kind.PAYMENT) : Kind.BOOKING;
        stack.ensureRunning();
        UUID occurrence = stack.seedOccurrence(4);
        String username = stack.seedCustomers(1).getFirst();
        var customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(username);
        List<UUID> seats = Journeys.seats(customer, occurrence).subList(0, 2);
        UUID hold = null;
        if (topic.equals(PAYMENTS)) {
            hold = Journeys.id(Journeys.acceptedHold(customer, occurrence, seats, Duration.ofSeconds(30)));
        }

        stack.armCrash(crashed, point, topic);
        stack.restart(crashed);
        if (crashed == Kind.BOOKING) {
            customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(username);
        }
        Instant started = Instant.now();
        String key = Journeys.key();
        JsonNode answer = null;
        try {
            answer = topic.equals(HOLDS) ? customer.hold(occurrence, seats, key) : customer.checkout(hold, key);
        } catch (IOException crashedMidRequest) {
            assertThat(crashedMidRequest).isNotInstanceOf(CustomerClient.ApiError.class);
        }
        assertThat(stack.service(crashed).awaitExit(Duration.ofSeconds(30))).as("crash exit code").isEqualTo(137);
        var kafka = new KafkaControl(stack.kafka);
        Kind consumer = topic.equals(HOLDS) ? Kind.INVENTORY : Kind.PAYMENT;
        String subject = crashSubject(stack.service(crashed).log());
        UUID crashedMessage;
        long crashedOffset = -1;
        int crashedPartition = -1;
        if (point.equals("receipt.after-commit")) {
            // The effect and receipt committed; the offset did not.
            crashedPartition = Integer.parseInt(subject.substring(0, subject.indexOf('@')));
            crashedOffset = Long.parseLong(subject.substring(subject.indexOf('@') + 1));
            crashedMessage =
                    UUID.fromString(
                            CustomerClient.JSON.readTree(kafka.value(topic, crashedPartition, crashedOffset))
                                    .get("messageId")
                                    .asString());
            String group = crashed == Kind.INVENTORY ? "inventory-catalog-v1" : "payment-workflows-v1";
            assertThat(kafka.committed(group, topic).getOrDefault(crashedPartition, 0L))
                    .as("offset of the crashed record not committed")
                    .isLessThanOrEqualTo(crashedOffset);
            assertThat(oracle.receipts(consumer, crashedMessage)).as("receipt committed before the crash").isEqualTo(1);
        } else {
            crashedMessage = UUID.fromString(subject);
        }

        stack.disarmCrash(crashed);
        stack.service(crashed).start(false);
        Instant restarted = Instant.now();
        if (crashed == Kind.BOOKING) {
            customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(username);
        }
        if (answer == null || point.startsWith("outbox")) {
            // The client never saw an answer: it retries with the same key, as the web client does.
            answer = topic.equals(HOLDS) ? customer.hold(occurrence, seats, key) : customer.checkout(hold, key);
        }
        UUID checkout;
        if (topic.equals(HOLDS)) {
            hold = Journeys.id(Journeys.awaitHold(customer, Journeys.id(answer), CONVERGE));
            checkout = Journeys.id(customer.checkout(hold, Journeys.key()));
        } else {
            checkout = Journeys.id(answer);
        }
        JsonNode terminal = Journeys.awaitTerminal(customer, checkout, CONVERGE);
        Duration converged = Duration.between(restarted, Instant.now());

        assertThat(terminal.get("status").asString()).isEqualTo("CONFIRMED");
        assertThat(converged).as("converged after restart").isLessThanOrEqualTo(CONVERGE);
        assertThat(oracle.duplicates()).isEmpty();
        var booking = stack.db(Kind.BOOKING);
        assertThat(booking.queryForObject(
                        "SELECT count(*) FROM booking.hold WHERE occurrence_id=?", Long.class, occurrence))
                .as("one hold for the key")
                .isEqualTo(1);
        assertThat(booking.queryForObject("SELECT count(*) FROM booking.checkout WHERE hold_id=?", Long.class, hold))
                .isEqualTo(1);

        String evidence;
        switch (point) {
            case "outbox.before-commit" -> {
                assertThat(booking.queryForObject(
                                "SELECT count(*) FROM messaging.outbox WHERE id=?", Long.class, crashedMessage))
                        .as("the crashed transaction rolled back")
                        .isZero();
                assertThat(kafka.recordsContaining(topic, crashedMessage.toString())).isZero();
                UUID retried = firstMessage(topic, started);
                assertThat(oracle.receipts(consumer, retried)).isEqualTo(1);
                evidence = "rolled back; retry with the same key staged " + retried + " once";
            }
            case "relay.after-send" -> {
                // The crashed row keeps its 30-second relay lease; only after it lapses is the row claimed and sent
                // again. The wait covers the lease from the moment of the crash, not from convergence.
                Duration resent =
                        Waits.timed(
                                Duration.ofSeconds(60),
                                "crashed message sent again",
                                () -> kafka.recordsContaining(topic, crashedMessage.toString()) == 2);
                assertThat(oracle.receipts(consumer, crashedMessage)).as("duplicate skipped by receipt").isEqualTo(1);
                evidence = "message " + crashedMessage + " on Kafka twice (second copy " + resent.toMillis()
                        + " ms into the wait, after the relay lease), one receipt";
            }
            case "receipt.after-commit" -> {
                String group = crashed == Kind.INVENTORY ? "inventory-catalog-v1" : "payment-workflows-v1";
                int partition = crashedPartition;
                long offset = crashedOffset;
                Waits.until(
                        Duration.ofSeconds(20),
                        "redelivered record committed",
                        () -> kafka.committed(group, topic).getOrDefault(partition, 0L) > offset);
                assertThat(kafka.recordsContaining(topic, crashedMessage.toString())).isEqualTo(1);
                assertThat(oracle.receipts(consumer, crashedMessage)).as("redelivery skipped by receipt").isEqualTo(1);
                evidence = "record " + subject + " redelivered and skipped by receipt";
            }
            default -> {
                assertThat(kafka.recordsContaining(topic, crashedMessage.toString())).isEqualTo(1);
                assertThat(oracle.receipts(consumer, crashedMessage)).isEqualTo(1);
                evidence = "committed message " + crashedMessage + " published once; retry returned it";
            }
        }
        AcceptanceLog.line("A1", point + " on " + topic + ": crashed " + crashed + ", converged " + converged.toMillis()
                + " ms after restart; " + evidence);
    }

    /** @return the subject the crashed process logged just before halting */
    static String crashSubject(java.nio.file.Path log) throws Exception {
        var matcher =
                java.util.regex.Pattern.compile("Messaging crash point reached .* subject=(\\S+); halting")
                        .matcher(java.nio.file.Files.readString(log));
        if (!matcher.find()) {
            throw new AssertionError("No crash line in " + log);
        }
        return matcher.group(1);
    }

    /** @return the first command Booking staged on the topic since the case started */
    UUID firstMessage(String topic, Instant since) {
        return stack.db(Kind.BOOKING)
                .queryForObject(
                        "SELECT id FROM messaging.outbox WHERE topic=? AND created_at>=? ORDER BY created_at LIMIT 1",
                        UUID.class,
                        topic,
                        Timestamp.from(since));
    }
}
