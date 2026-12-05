package com.danven.systemtests;

import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Drives many purchases at once on virtual threads, one logged-in customer each, with submissions spread evenly over a
 * window. Each purchase: hold, wait for acceptance, checkout, wait for a terminal state; selected ones then cancel and
 * wait for the refund. Accounts, catalog and logins are prepared before the timed window starts.
 */
final class BurstDriver {
    /**
     * One purchase's measured outcome. {@code holdRejection} is Inventory's reason when it decided the hold request
     * against the customer (a valid decision, not an error); {@code error} is set when a step failed instead of
     * reaching a state.
     */
    record Outcome(
            int index,
            String holdRejection,
            UUID checkout,
            Instant submitted,
            Instant terminal,
            String status,
            boolean cancelled,
            String cancellation,
            int seats,
            String error) {
        Duration latency() {
            return terminal == null ? null : Duration.between(submitted, terminal);
        }
    }

    private BurstDriver() {}

    /**
     * @param customers one logged-in client per purchase
     * @param seatGroups seats per purchase, disjoint
     * @param window submissions spread evenly over this time
     * @param cancel purchase indexes to cancel once confirmed
     * @param timeout per purchase, from its submission
     */
    static List<Outcome> run(
            UUID occurrence,
            List<CustomerClient> customers,
            List<List<UUID>> seatGroups,
            Duration window,
            Set<Integer> cancel,
            Duration timeout)
            throws Exception {
        int count = seatGroups.size();
        long spacing = count <= 1 ? 0 : window.toNanos() / (count - 1);
        long start = System.nanoTime();
        var futures = new ArrayList<Future<Outcome>>();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                int index = i;
                futures.add(threads.submit(() -> {
                    long due = start + index * spacing;
                    long wait = due - System.nanoTime();
                    if (wait > 0) {
                        TimeUnit.NANOSECONDS.sleep(wait);
                    }
                    return purchase(
                            index, occurrence, customers.get(index), seatGroups.get(index), cancel.contains(index), timeout);
                }));
            }
            var outcomes = new ArrayList<Outcome>();
            for (var future : futures) {
                outcomes.add(future.get(timeout.toSeconds() + window.toSeconds() + 120, TimeUnit.SECONDS));
            }
            return outcomes;
        }
    }

    private static Outcome purchase(
            int index, UUID occurrence, CustomerClient customer, List<UUID> seats, boolean cancel, Duration timeout) {
        Instant submitted = Instant.now();
        UUID checkout = null;
        try {
            JsonNode hold = Journeys.decidedHold(
                    customer, Journeys.id(customer.hold(occurrence, seats, Journeys.key())), timeout);
            if (!hold.get("creationStatus").asString().equals("ACCEPTED")) {
                return new Outcome(index, hold.get("reason").asString(), null, submitted, Instant.now(),
                        "HOLD_" + hold.get("creationStatus").asString(), cancel, null, seats.size(), null);
            }
            checkout = Journeys.id(customer.checkout(Journeys.id(hold), Journeys.key()));
            JsonNode terminal = Journeys.awaitTerminal(customer, checkout, remaining(submitted, timeout));
            Instant at = Instant.now();
            String status = terminal.get("status").asString();
            String cancellation = null;
            if (cancel && status.equals("CONFIRMED")) {
                UUID booking = UUID.fromString(terminal.get("bookingId").asString());
                customer.cancel(booking, Journeys.key());
                JsonNode[] seen = new JsonNode[1];
                Waits.until(
                        Duration.ofSeconds(90),
                        "booking " + booking + " refunded",
                        () -> {
                            seen[0] = customer.booking(booking);
                            JsonNode c = seen[0].get("cancellation");
                            return c != null && !c.isNull() && c.get("refund") != null && !c.get("refund").isNull()
                                    && c.get("refund").get("status").asString().equals("REFUNDED");
                        });
                cancellation = seen[0].get("status").asString() + "/REFUNDED";
            }
            return new Outcome(index, null, checkout, submitted, at, status, cancel, cancellation, seats.size(), null);
        } catch (Throwable failure) {
            return new Outcome(index, null, checkout, submitted, null, null, cancel, null, seats.size(), failure.toString());
        }
    }

    private static Duration remaining(Instant since, Duration timeout) {
        Duration left = timeout.minus(Duration.between(since, Instant.now()));
        return left.isNegative() ? Duration.ofSeconds(1) : left;
    }

    /** @return percentile of the purchases' latencies in milliseconds, nearest rank; rejected holds excluded */
    static long percentile(List<Outcome> outcomes, double p) {
        var values = outcomes.stream().filter(o -> o.checkout() != null).map(Outcome::latency).filter(d -> d != null).mapToLong(Duration::toMillis).sorted().toArray();
        if (values.length == 0) {
            return -1;
        }
        int rank = (int) Math.ceil(p / 100.0 * values.length);
        return values[Math.max(0, Math.min(values.length - 1, rank - 1))];
    }
}
