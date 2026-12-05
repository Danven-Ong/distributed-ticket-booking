package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * A3: one service stopped while work is in flight.
 *
 * <ul>
 *   <li>A3a: Payment stopped 60 s with 10 checkouts in flight: they wait (pending, no refund, no failure inferred from
 *       silence) and are terminal within 60 s of its restart.
 *   <li>A3b: Inventory stopped 60 s with 10 holds and 5 finalizations in flight: holds are decided after its restart on
 *       fresh database time, finalizations complete.
 *   <li>A3c: Reporting stopped for a whole checkout run: purchases complete as with Reporting up, and Reporting catches
 *       up within 30 s of its restart and reconciles exactly. The fast suite runs it with 10 checkouts, acceptance with
 *       30.
 * </ul>
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ServiceOutageIT {
    static final Duration OUTAGE = Duration.ofSeconds(60);
    ServiceStack stack;
    ServiceStack own;

    @AfterAll
    void stop() {
        if (own != null) {
            own.close();
        }
    }

    /** Timed scenarios use a stack of their own, never the fast suite's. */
    void acceptanceStack() throws Exception {
        if (own == null) {
            SharedStack.release();
            own = new ServiceStack(SystemPaths.run("acceptance", "a3-outages"), Duration.ofSeconds(30)).start();
        }
        stack = own;
    }

    @Tag("acceptance")
    @Test
    void reportingOutageDuringThirtyCheckouts() throws Exception {
        acceptanceStack();
        reportingOutage(30, Duration.ofSeconds(15));
    }

    @Tag("acceptance")
    @Test
    void paymentOutageWithTenCheckoutsInFlight() throws Exception {
        acceptanceStack();
        stack.ensureRunning();
        UUID occurrence = stack.seedOccurrence(20);
        var customers = login(stack.seedCustomers(10));
        var seats = Journeys.seats(customers.getFirst(), occurrence);
        var holds = new ArrayList<UUID>();
        for (int i = 0; i < 10; i++) {
            holds.add(Journeys.id(Journeys.acceptedHold(customers.get(i), occurrence, seats.subList(2 * i, 2 * i + 2), Duration.ofSeconds(30))));
        }
        stack.kill(Kind.PAYMENT);
        Instant stopped = Instant.now();
        var checkouts = new ArrayList<UUID>();
        for (int i = 0; i < 10; i++) {
            checkouts.add(Journeys.id(customers.get(i).checkout(holds.get(i), Journeys.key())));
        }
        Thread.sleep(Math.max(0, OUTAGE.minus(Duration.between(stopped, Instant.now())).toMillis()));
        for (int i = 0; i < 10; i++) {
            assertThat(customers.get(i).checkout(checkouts.get(i)).get("status").asString())
                    .as("waiting, no failure inferred from silence")
                    .isEqualTo("PAYMENT_PENDING");
        }
        assertThat(stack.db(Kind.PAYMENT).queryForObject("SELECT count(*) FROM payment.refund", Long.class))
                .as("no refund during the outage")
                .isZero();
        stack.service(Kind.PAYMENT).start(false);
        Instant restarted = Instant.now();
        Instant last = restarted;
        for (int i = 0; i < 10; i++) {
            var terminal = Journeys.awaitTerminal(customers.get(i), checkouts.get(i), OUTAGE);
            assertThat(terminal.get("status").asString()).isEqualTo("CONFIRMED");
            last = Instant.now();
        }
        Duration allTerminal = Duration.between(restarted, last);
        assertThat(allTerminal).isLessThanOrEqualTo(OUTAGE);
        assertThat(new DatabaseOracle(stack).duplicates()).isEmpty();
        AcceptanceLog.line("A3a", "Payment stopped " + OUTAGE.toSeconds() + " s with 10 checkouts in flight: all"
                + " PAYMENT_PENDING, no refunds; all CONFIRMED " + allTerminal.toMillis() + " ms after restart");
    }

    @Tag("acceptance")
    @Test
    void inventoryOutageWithHoldsAndFinalizationsInFlight() throws Exception {
        acceptanceStack();
        stack.ensureRunning();
        UUID occurrence = stack.seedOccurrence(30);
        var customers = login(stack.seedCustomers(15));
        var seats = Journeys.seats(customers.getFirst(), occurrence);
        var accepted = new ArrayList<UUID>();
        for (int i = 0; i < 5; i++) {
            accepted.add(Journeys.id(Journeys.acceptedHold(customers.get(i), occurrence, seats.subList(2 * i, 2 * i + 2), Duration.ofSeconds(30))));
        }
        // Checkout creation needs a live Inventory observation, so the finalizations in flight are checkouts created
        // just before the stop: their payments complete during the outage, their finalizations cannot.
        var checkouts = new ArrayList<UUID>();
        for (int i = 0; i < 5; i++) {
            checkouts.add(Journeys.id(customers.get(i).checkout(accepted.get(i), Journeys.key())));
        }
        stack.kill(Kind.INVENTORY);
        Instant stopped = Instant.now();
        // Inventory refuses a hold command older than 28 s instead of allocating it late. Holds requested at the start
        // of the outage must be rejected on that deadline; holds requested just before the restart must be allocated
        // on fresh database time with an expiry inside their request's deadline. Never a stale hold.
        var early = new ArrayList<UUID>();
        for (int i = 5; i < 10; i++) {
            early.add(pendingHold(customers.get(i), occurrence, seats.subList(2 * i, 2 * i + 2)));
        }
        Thread.sleep(Math.max(0, OUTAGE.minus(Duration.between(stopped, Instant.now())).toMillis()));
        var during = new ArrayList<String>();
        for (int i = 0; i < 5; i++) {
            during.add(customers.get(i).checkout(checkouts.get(i)).get("status").asString());
        }
        assertThat(during).as("nothing confirmed without Inventory").allMatch(Journeys.PENDING::contains);
        var late = new ArrayList<UUID>();
        var requested = new ArrayList<Instant>();
        for (int i = 10; i < 15; i++) {
            requested.add(Instant.now());
            late.add(pendingHold(customers.get(i), occurrence, seats.subList(2 * i, 2 * i + 2)));
        }
        Instant restarting = Instant.now();
        stack.service(Kind.INVENTORY).start(false);
        Instant restarted = Instant.now();
        for (int i = 0; i < 5; i++) {
            var hold = Journeys.decidedHold(customers.get(5 + i), early.get(i), OUTAGE);
            assertThat(hold.get("creationStatus").asString()).isEqualTo("REJECTED");
            assertThat(hold.get("reason").asString()).as("expired deadline rejected").isEqualTo("COMMAND_TOO_OLD");
        }
        for (int i = 0; i < 5; i++) {
            var hold = Journeys.decidedHold(customers.get(10 + i), late.get(i), OUTAGE);
            assertThat(hold.get("creationStatus").asString()).as(hold.toString()).isEqualTo("ACCEPTED");
            Instant decided = Instant.parse(hold.get("createdAt").asString());
            assertThat(decided).as("allocated on fresh database time").isAfter(restarting);
            assertThat(Instant.parse(hold.get("expiresAt").asString()))
                    .as("expiry inside the request's deadline")
                    .isAfter(decided)
                    .isBefore(requested.get(i).plusSeconds(300));
        }
        for (int i = 0; i < 5; i++) {
            assertThat(Journeys.awaitTerminal(customers.get(i), checkouts.get(i), OUTAGE).get("status").asString())
                    .isEqualTo("CONFIRMED");
        }
        Duration settled = Duration.between(restarted, Instant.now());
        assertThat(new DatabaseOracle(stack).duplicates()).isEmpty();
        AcceptanceLog.line("A3b", "Inventory stopped " + OUTAGE.toSeconds() + " s with 10 holds and 5 finalizations in"
                + " flight: checkouts at the end of the outage " + during + "; 5 holds requested at the stop rejected"
                + " COMMAND_TOO_OLD, 5 requested before the restart allocated on fresh time (restart took "
                + Duration.between(restarting, restarted).toMillis() + " ms); finalizations CONFIRMED; settled "
                + settled.toMillis() + " ms after restart");
    }

    @Tag("fast")
    @Test
    void reportingOutageDoesNotTouchCheckoutsAndCatchesUpAfterRestart() throws Exception {
        stack = SharedStack.get();
        reportingOutage(10, Duration.ofSeconds(5));
    }

    void reportingOutage(int checkouts, Duration window) throws Exception {
        stack.ensureRunning();
        UUID occurrence = stack.seedOccurrence(checkouts * 2);
        var customers = login(stack.seedCustomers(checkouts));
        var seats = Journeys.seats(customers.getFirst(), occurrence);
        var groups = new ArrayList<List<UUID>>();
        for (int i = 0; i < checkouts; i++) {
            groups.add(seats.subList(2 * i, 2 * i + 2));
        }

        stack.kill(Kind.REPORTING);
        var outcomes = BurstDriver.run(occurrence, customers, groups, window, Set.of(), Duration.ofSeconds(60));
        assertThat(outcomes).allSatisfy(o -> {
            assertThat(o.error()).isNull();
            assertThat(o.status()).isEqualTo("CONFIRMED");
        });

        stack.service(Kind.REPORTING).start(false);
        Instant restarted = Instant.now();
        var oracle = new DatabaseOracle(stack);
        var expected = oracle.totals(occurrence);
        var reporting = new ReportingClient(stack.service(Kind.REPORTING).base());
        Duration caughtUp =
                Waits.timed(
                        Duration.ofSeconds(30),
                        "Reporting reconciles after restart",
                        () -> reporting.totals(occurrence).equals(expected));
        assertThat(expected.confirmedBookings()).isEqualTo(checkouts);
        assertThat(oracle.duplicates()).isEmpty();
        AcceptanceLog.line("A3c", checkouts + " checkouts with Reporting stopped, all CONFIRMED (p95 "
                + BurstDriver.percentile(outcomes, 95) + " ms); Reporting reconciled " + caughtUp.toMillis()
                + " ms after its restart at " + restarted);
    }

    /** Requests a hold while Inventory is down: admitted as pending. */
    static UUID pendingHold(CustomerClient customer, UUID occurrence, List<UUID> seats) throws Exception {
        var hold = customer.hold(occurrence, seats, Journeys.key());
        assertThat(hold.get("creationStatus").asString()).as("admitted as pending").isEqualTo("PENDING");
        return Journeys.id(hold);
    }

    List<CustomerClient> login(List<String> usernames) throws Exception {
        var clients = new ArrayList<CustomerClient>();
        for (String name : usernames) {
            clients.add(new CustomerClient(stack.service(Kind.BOOKING).base()).login(name));
        }
        return clients;
    }
}
