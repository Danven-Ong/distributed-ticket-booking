package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * A5: Payment quarantines a checkout's payment command (a consumer defect, armed with {@code messaging.reject-key}).
 * Booking's status queries for that checkout are the stream's successors: they park behind the missing sequence while
 * unrelated checkouts on the same partition keep completing. After the fixed deploy (a restart without the defect) the
 * operator replays the quarantined command; it applies, the parked successors drain in sequence order, and the
 * checkout confirms. No sequence is skipped.
 */
@Tag("fast")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ParkingRepairIT {
    static final String COMMANDS = "payment.commands.v1";
    static final Duration GRACE = Duration.ofSeconds(2);
    ServiceStack stack;
    KafkaControl kafka;

    @BeforeAll
    void stack() throws Exception {
        stack = SharedStack.get();
        kafka = new KafkaControl(stack.kafka);
    }

    private static final int UNRELATED_TRIES = 20;

    @Test
    void quarantinedCommandBlocksOnlyItsCheckoutAndReplayDrainsItsParkedSuccessorsInOrder() throws Exception {
        stack.ensureRunning();
        // Up to UNRELATED_TRIES other checkouts, one seat each, until one lands on the blocked partition: each has a
        // one-in-three chance, so 20 tries all miss about once in 3,300 runs (8 tries missed about once in 26).
        UUID occurrence = stack.seedOccurrence(2 + UNRELATED_TRIES);
        var customers = stack.seedCustomers(1 + UNRELATED_TRIES);
        var customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(customers.getFirst());
        var seats = Journeys.seats(customer, occurrence);
        UUID hold = Journeys.id(Journeys.acceptedHold(customer, occurrence, seats.subList(0, 2), Duration.ofSeconds(30)));

        // The defective Payment build meets this checkout's command first.
        stack.kill(Kind.PAYMENT);
        UUID checkout = Journeys.id(customer.checkout(hold, Journeys.key()));
        Waits.until(
                Duration.ofSeconds(20),
                "payment command published",
                () -> !kafka.locate(COMMANDS, checkout.toString()).isEmpty());
        int partition = kafka.locate(COMMANDS, checkout.toString()).getFirst().partition();
        stack.service(Kind.PAYMENT).arg("messaging.reject-key", checkout.toString());
        stack.service(Kind.PAYMENT).start(false);
        var payment = stack.db(Kind.PAYMENT);
        Waits.until(
                Duration.ofSeconds(30),
                "command quarantined",
                () -> payment.queryForObject(
                                "SELECT count(*) FROM messaging.quarantine WHERE record_key=? AND resolved_at IS NULL",
                                Long.class,
                                checkout.toString())
                        == 1);
        Waits.until(
                Duration.ofSeconds(40),
                "status queries parked behind the quarantined command",
                () -> parked(checkout, "PARKED") >= 2);

        // Unrelated checkouts on the same partition still apply within the grace period plus ten seconds.
        int unrelated = 0;
        for (int i = 1; i < customers.size() && unrelated == 0; i++) {
            var other = new CustomerClient(stack.service(Kind.BOOKING).base()).login(customers.get(i));
            UUID otherHold =
                    Journeys.id(Journeys.acceptedHold(
                            other, occurrence, seats.subList(1 + i, 2 + i), Duration.ofSeconds(30)));
            UUID otherCheckout = Journeys.id(other.checkout(otherHold, Journeys.key()));
            Waits.until(
                    Duration.ofSeconds(20),
                    "unrelated command published",
                    () -> !kafka.locate(COMMANDS, otherCheckout.toString()).isEmpty());
            Instant published = Instant.now();
            Duration applied =
                    Waits.timed(
                            GRACE.plusSeconds(10),
                            "unrelated checkout's command applied",
                            () -> payment.queryForObject(
                                            "SELECT count(*) FROM payment.attempt WHERE checkout_id=?",
                                            Long.class,
                                            otherCheckout)
                                    > 0);
            assertThat(Journeys.awaitTerminal(other, otherCheckout, Duration.ofSeconds(30)).get("status").asString())
                    .isEqualTo("CONFIRMED");
            if (kafka.locate(COMMANDS, otherCheckout.toString()).getFirst().partition() == partition) {
                unrelated++;
                AcceptanceLog.line("A5", "unrelated checkout on partition " + partition + " applied "
                        + applied.toMillis() + " ms after publication (from " + published + ") while the stream was parked");
            }
        }
        assertThat(unrelated).as("an unrelated checkout shared the blocked partition").isEqualTo(1);
        assertThat(customer.checkout(checkout).get("status").asString()).isEqualTo("PAYMENT_PENDING");
        assertThat(payment.queryForObject(
                        "SELECT count(*) FROM payment.attempt WHERE checkout_id=?", Long.class, checkout))
                .as("nothing of the blocked stream applied")
                .isZero();

        // The fixed deploy, then the operator's replay (what messaging-quarantine.ps1 -Mode Replay records).
        stack.service(Kind.PAYMENT).arg("messaging.reject-key", null);
        stack.restart(Kind.PAYMENT);
        long parkedBeforeReplay = parked(checkout, "PARKED");
        assertThat(payment.update(
                        "UPDATE messaging.quarantine SET replay_requested_at=clock_timestamp(),replay_error=NULL WHERE"
                                + " record_key=? AND resolved_at IS NULL",
                        checkout.toString()))
                .isEqualTo(1);
        Waits.until(
                Duration.ofSeconds(30),
                "replayed",
                () -> "REPLAYED"
                        .equals(payment.queryForObject(
                                "SELECT COALESCE(resolution,'') FROM messaging.quarantine WHERE record_key=?",
                                String.class,
                                checkout.toString())));
        Waits.until(Duration.ofSeconds(30), "parked successors drained", () -> parked(checkout, "PARKED") == 0);
        var terminal = Journeys.awaitTerminal(customer, checkout, Duration.ofSeconds(60));
        assertThat(terminal.get("status").asString()).isEqualTo("CONFIRMED");

        List<Long> applied =
                payment.queryForList(
                        "SELECT sequence FROM messaging.receipt WHERE aggregate_id=? ORDER BY processed_at, sequence",
                        Long.class,
                        checkout);
        assertThat(applied).as("applied in sequence order, none skipped").isSorted();
        for (int i = 0; i < applied.size(); i++) {
            assertThat(applied.get(i)).isEqualTo(i + 1L);
        }
        assertThat(parked(checkout, "APPLIED")).isGreaterThanOrEqualTo(parkedBeforeReplay);
        assertThat(new DatabaseOracle(stack).duplicates()).isEmpty();
        AcceptanceLog.line("A5", "checkout " + checkout + ": command quarantined, " + parkedBeforeReplay
                + " successors parked; replay applied sequence 1 then drained " + (applied.size() - 1)
                + " in order; CONFIRMED");
    }

    private long parked(UUID aggregate, String state) {
        return stack.db(Kind.PAYMENT)
                .queryForObject(
                        "SELECT count(*) FROM messaging.parked_message WHERE aggregate_id=? AND state=?",
                        Long.class,
                        aggregate,
                        state);
    }
}
