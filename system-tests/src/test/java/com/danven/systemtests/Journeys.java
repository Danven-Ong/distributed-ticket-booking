package com.danven.systemtests;

import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Customer journeys built from {@link CustomerClient} calls, with the brief's meaning of "terminal". */
final class Journeys {
    /** Pending states; everything else (CONFIRMED, CANCELLED, REFUNDED, DECLINED, EXPIRED, ACTION_REQUIRED) is terminal. */
    static final Set<String> PENDING = Set.of("PAYMENT_PENDING", "FINALIZATION_PENDING", "REFUND_PENDING", "REFUND_REQUIRED");

    private Journeys() {}

    static String key() {
        return UUID.randomUUID().toString();
    }

    /** @return the accepted hold */
    static JsonNode acceptedHold(CustomerClient customer, UUID occurrence, List<UUID> seats, Duration timeout)
            throws Exception {
        JsonNode hold = customer.hold(occurrence, seats, key());
        return awaitHold(customer, id(hold), timeout);
    }

    static JsonNode awaitHold(CustomerClient customer, UUID hold, Duration timeout) throws Exception {
        var decided = decidedHold(customer, hold, timeout);
        if (!decided.get("creationStatus").asString().equals("ACCEPTED")) {
            throw new AssertionError("Hold " + hold + " not accepted: " + decided);
        }
        return decided;
    }

    /** @return the hold once Inventory decided it, accepted or rejected */
    static JsonNode decidedHold(CustomerClient customer, UUID hold, Duration timeout) throws Exception {
        JsonNode[] seen = new JsonNode[1];
        Waits.until(
                timeout,
                "hold " + hold + " decided",
                () -> {
                    seen[0] = customer.hold(hold);
                    return !seen[0].get("creationStatus").asString().equals("PENDING");
                });
        return seen[0];
    }

    static JsonNode awaitTerminal(CustomerClient customer, UUID checkout, Duration timeout) throws Exception {
        JsonNode[] seen = new JsonNode[1];
        Waits.until(
                timeout,
                "checkout " + checkout + " terminal",
                () -> {
                    seen[0] = customer.checkout(checkout);
                    return !PENDING.contains(seen[0].get("status").asString());
                });
        return seen[0];
    }

    static UUID id(JsonNode node) {
        return UUID.fromString(node.get("id").asString());
    }

    /** @return seat IDs of the occurrence, in listing order */
    static List<UUID> seats(CustomerClient customer, UUID occurrence) throws Exception {
        var seats = new java.util.ArrayList<UUID>();
        for (JsonNode seat : customer.seats(occurrence)) {
            seats.add(UUID.fromString(seat.get("id").asString()));
        }
        return seats;
    }
}
