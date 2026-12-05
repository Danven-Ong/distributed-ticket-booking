package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

/** The harness itself: the whole system from packaged jars completes one purchase and Reporting reconciles it. */
@Tag("fast")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class StackSmokeIT {
    ServiceStack stack;

    @BeforeAll
    void start() throws Exception {
        stack = SharedStack.get();
    }

    @Test
    void onePurchaseConfirmsAndReportingReconciles() throws Exception {
        UUID occurrence = stack.seedOccurrence(10);
        var alice = new CustomerClient(stack.service(Kind.BOOKING).base()).login("alice");
        var seats = Journeys.seats(alice, occurrence);
        var hold = Journeys.acceptedHold(alice, occurrence, List.of(seats.get(0), seats.get(1)), Duration.ofSeconds(30));
        var checkout = alice.checkout(Journeys.id(hold), Journeys.key());
        var terminal = Journeys.awaitTerminal(alice, Journeys.id(checkout), Duration.ofSeconds(60));
        assertThat(terminal.get("status").asString()).isEqualTo("CONFIRMED");

        var oracle = new DatabaseOracle(stack);
        assertThat(oracle.duplicates()).isEmpty();
        var reporting = new ReportingClient(stack.service(Kind.REPORTING).base());
        var expected = oracle.totals(occurrence);
        assertThat(expected.confirmedBookings()).isEqualTo(1);
        Waits.until(Duration.ofSeconds(30), "Reporting matches", () -> reporting.totals(occurrence).equals(expected));
    }
}
