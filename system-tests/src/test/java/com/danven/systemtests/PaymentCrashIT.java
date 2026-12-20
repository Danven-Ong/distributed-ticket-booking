package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Payment is killed while several charges are open at the provider; after a restart each customer is charged once. */
@Tag("fast")
class PaymentCrashIT {
    @Test
    void chargesOpenAtACrashSettleOnceAfterRestart() throws Exception {
        var stack = SharedStack.get();
        stack.ensureRunning();
        var oracle = new DatabaseOracle(stack);
        // Slow enough to catch charges in progress, within Payment's two-second provider timeout.
        stack.service(Kind.SIMULATOR).env("SIMULATOR_RESPONSE_DELAY_MS", "1500");
        stack.restart(Kind.SIMULATOR);
        try {
            int buyers = 5;
            UUID occurrence = stack.seedOccurrence(2 * buyers);
            var customers = new ArrayList<CustomerClient>();
            var holds = new ArrayList<UUID>();
            for (String name : stack.seedCustomers(buyers)) {
                var customer = new CustomerClient(stack.service(Kind.BOOKING).base()).login(name);
                List<UUID> seats = Journeys.seats(customer, occurrence).subList(2 * holds.size(), 2 * holds.size() + 2);
                holds.add(Journeys.id(Journeys.acceptedHold(customer, occurrence, seats, Duration.ofSeconds(30))));
                customers.add(customer);
            }
            var checkouts = new ArrayList<UUID>();
            for (int i = 0; i < buyers; i++) {
                checkouts.add(Journeys.id(customers.get(i).checkout(holds.get(i), Journeys.key())));
            }
            Waits.until(Duration.ofSeconds(20), "several charges open", () -> open(stack, checkouts) >= 3);
            stack.kill(Kind.PAYMENT);
            assertThat(open(stack, checkouts)).as("charges open at the crash").isGreaterThanOrEqualTo(2);

            stack.service(Kind.PAYMENT).start(false);
            for (int i = 0; i < buyers; i++) {
                var terminal = Journeys.awaitTerminal(customers.get(i), checkouts.get(i), Duration.ofSeconds(60));
                assertThat(terminal.get("status").asString()).isEqualTo("CONFIRMED");
            }
            assertThat(oracle.duplicates()).isEmpty();
        } finally {
            stack.service(Kind.SIMULATOR).env("SIMULATOR_RESPONSE_DELAY_MS", "0");
            stack.restart(Kind.SIMULATOR);
            stack.ensureRunning();
        }
    }

    /** @return payments a worker has taken whose outcome is not saved yet */
    private static long open(ServiceStack stack, List<UUID> checkouts) {
        return stack.db(Kind.PAYMENT)
                .queryForObject(
                        "SELECT count(*) FROM payment.attempt WHERE status='PENDING' AND poll_count>0 AND checkout_id=ANY(?)",
                        Long.class,
                        (Object) checkouts.toArray(new UUID[0]));
    }
}
