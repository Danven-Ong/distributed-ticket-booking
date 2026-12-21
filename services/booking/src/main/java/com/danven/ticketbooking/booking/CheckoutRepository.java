package com.danven.ticketbooking.booking;

import com.danven.ticketbooking.messaging.CheckoutFactContracts;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.*;
import java.util.*;

/** Booking-only SQL. Financial state here is an observation received from Payment over Kafka. */
@Repository
class CheckoutRepository {
    private final JdbcClient jdbc;

    CheckoutRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void lockAccount(UUID owner) {
        jdbc.sql("SELECT id FROM auth.account WHERE id=:id FOR UPDATE").param("id", owner).query(UUID.class).single();
    }

    Optional<Key> key(UUID owner, String op, String key) {
        return jdbc.sql(
                        "SELECT binding,checkout_id,payment_request_id FROM booking.checkout_request WHERE owner_id=:owner AND operation=:op AND request_key=:key")
                .param("owner", owner)
                .param("op", op)
                .param("key", key)
                .query((r, n) -> new Key(r.getString(1), r.getObject(2, UUID.class), r.getObject(3, UUID.class)))
                .optional();
    }

    void saveKey(UUID owner, String op, String key, String binding, UUID checkout, UUID request) {
        jdbc.sql(
                        "INSERT INTO booking.checkout_request(owner_id,operation,request_key,binding,checkout_id,payment_request_id) VALUES (:owner,:op,:key,:binding,:checkout,:request)")
                .param("owner", owner)
                .param("op", op)
                .param("key", key)
                .param("binding", binding)
                .param("checkout", checkout)
                .param("request", request)
                .update();
    }

    Optional<UUID> forHold(UUID hold) {
        return jdbc.sql("SELECT id FROM booking.checkout WHERE hold_id=:hold")
                .param("hold", hold)
                .query(UUID.class)
                .optional();
    }

    Optional<Row> row(UUID id, UUID owner, boolean lock) {
        return jdbc.sql(
                        "SELECT * FROM booking.checkout WHERE id=:id"
                                + (owner == null ? "" : " AND owner_id=:owner")
                                + (lock ? " FOR UPDATE" : ""))
                .param("id", id)
                .param("owner", owner)
                .query(
                        (r, n) ->
                                new Row(
                                        id,
                                        r.getObject("owner_id", UUID.class),
                                        r.getObject("hold_id", UUID.class),
                                        r.getLong("amount_minor"),
                                        r.getString("currency"),
                                        r.getObject("deadline", OffsetDateTime.class).toInstant(),
                                        r.getObject("current_request_id", UUID.class),
                                        r.getString("resolution")))
                .optional();
    }

    void create(UUID id, UUID owner, HoldResponse hold, long amount, List<CheckoutResponse.Price> prices) {
        jdbc.sql(
                        "INSERT INTO booking.checkout(id,owner_id,hold_id,amount_minor,currency,deadline) VALUES (:id,:owner,:hold,:amount,'SGD',:deadline)")
                .param("id", id)
                .param("owner", owner)
                .param("hold", hold.id())
                .param("amount", amount)
                .param("deadline", utc(hold.expiresAt()))
                .update();
        for (var p : prices) {
            jdbc.sql("INSERT INTO booking.checkout_seat VALUES (:id,:seat,:price)")
                    .param("id", id)
                    .param("seat", p.seatId())
                    .param("price", p.priceMinor())
                    .update();
        }
    }

    UUID newRequest(UUID checkout, UUID previous) {
        UUID id = UUID.randomUUID();
        jdbc.sql(
                        "INSERT INTO booking.payment_request(id,checkout_id,previous_payment_id) VALUES (:id,:checkout,:previous)")
                .param("id", id)
                .param("checkout", checkout)
                .param("previous", previous)
                .update();
        jdbc.sql("UPDATE booking.checkout SET current_request_id=:request WHERE id=:checkout")
                .param("request", id)
                .param("checkout", checkout)
                .update();
        return id;
    }

    Optional<UUID> successor(UUID previous) {
        return jdbc.sql("SELECT id FROM booking.payment_request WHERE previous_payment_id=:id")
                .param("id", previous)
                .query(UUID.class)
                .optional();
    }

    Optional<Request> request(UUID checkout, UUID id) {
        return jdbc.sql(
                        "SELECT * FROM booking.payment_request WHERE id=:id"
                                + (checkout == null ? "" : " AND checkout_id=:checkout"))
                .param("id", id)
                .param("checkout", checkout)
                .query(
                        (r, n) ->
                                new Request(
                                        id,
                                        r.getObject("checkout_id", UUID.class),
                                        r.getObject("previous_payment_id", UUID.class),
                                        r.getObject("payment_id", UUID.class),
                                        r.getString("phase"),
                                        r.getString("observed_status"),
                                        r.getLong("observed_version"),
                                        r.getObject("observed_at", OffsetDateTime.class) == null
                                                ? null
                                                : r.getObject("observed_at", OffsetDateTime.class).toInstant(),
                                        r.getBoolean("action_required"),
                                        r.getBoolean("payment_attention"),
                                        r.getObject("refund_command_id", UUID.class),
                                        r.getObject("refund_id", UUID.class),
                                        r.getObject("phase_started_at", OffsetDateTime.class).toInstant(),
                                        r.getInt("poll_count"),
                                        r.getLong("generation"),
                                        r.getObject("payment_sent_at") != null,
                                        r.getObject("refund_sent_at") != null,
                                        r.getString("last_error")))
                .optional();
    }

    /** @return the request whose refund command has this operation ID */
    Optional<UUID> byRefundCommand(UUID command) {
        return jdbc.sql("SELECT id FROM booking.payment_request WHERE refund_command_id=:id")
                .param("id", command)
                .query(UUID.class)
                .optional();
    }

    /** @return the request already bound to this Payment-owned attempt */
    Optional<UUID> byPayment(UUID payment) {
        return jdbc.sql("SELECT id FROM booking.payment_request WHERE payment_id=:id")
                .param("id", payment)
                .query(UUID.class)
                .optional();
    }

    /** Records that the RequestPayment command is in the outbox; the first status query waits five seconds. */
    void paymentSent(UUID request) {
        jdbc.sql(
                        "UPDATE booking.payment_request SET payment_sent_at=clock_timestamp(),"
                                + "next_poll_at=clock_timestamp()+interval '5 seconds' WHERE id=:id")
                .param("id", request)
                .update();
    }

    /** Records that the RequestRefund command is in the outbox; the first status query waits five seconds. */
    void refundSent(UUID request) {
        jdbc.sql(
                        "UPDATE booking.payment_request SET refund_sent_at=clock_timestamp(),"
                                + "next_poll_at=clock_timestamp()+interval '5 seconds' WHERE id=:id")
                .param("id", request)
                .update();
    }

    Optional<UUID> booking(UUID checkout) {
        return jdbc.sql("SELECT id FROM booking.confirmed_booking WHERE checkout_id=:id")
                .param("id", checkout)
                .query(UUID.class)
                .optional();
    }

    CheckoutResponse response(Row row, HoldResponse hold) {
        var request = request(row.id(), row.current()).orElseThrow();
        UUID booking = booking(row.id()).orElse(null);
        var operation = inventoryOperation(row.id());
        String status = status(row, request, operation, booking);
        var prices =
                jdbc.sql("SELECT seat_id,price_minor FROM booking.checkout_seat WHERE checkout_id=:id ORDER BY seat_id")
                        .param("id", row.id())
                        .query((r, n) -> new CheckoutResponse.Price(r.getObject(1, UUID.class), r.getLong(2)))
                        .list();
        return new CheckoutResponse(
                row.id(),
                row.hold(),
                row.amount(),
                row.currency(),
                row.deadline(),
                status,
                booking,
                request.view(),
                prices,
                operation);
    }

    private CheckoutResponse.InventoryOperation inventoryOperation(UUID checkout) {
        return jdbc.sql(
                        "SELECT id,kind,outcome,reason FROM booking.inventory_operation WHERE checkout_id=:id ORDER BY requested_at DESC,id DESC LIMIT 1")
                .param("id", checkout)
                .query(
                        (r, n) ->
                                new CheckoutResponse.InventoryOperation(
                                        r.getObject(1, UUID.class), r.getString(2), r.getString(3), r.getString(4)))
                .optional()
                .orElse(null);
    }

    private String status(
            Row row, Request request, CheckoutResponse.InventoryOperation operation, UUID booking) {
        if (row.resolution().equals("CANCELLED")) {
            return "CANCELLED";
        }
        if (operation != null && operation.status().equals("ACTION_REQUIRED")) {
            return "ACTION_REQUIRED";
        }
        if (operation != null && operation.kind().equals("CancelAllocation") && operation.status().equals("PENDING")) {
            return "CANCELLING";
        }
        if (request.phase().equals("INVENTORY")) {
            return "FINALIZATION_PENDING";
        }
        if (booking != null) {
            return "CONFIRMED";
        }
        if (request.attention() || request.paymentAttention()) {
            return "ACTION_REQUIRED";
        }
        if (row.resolution().equals("EXPIRED")) {
            return "EXPIRED";
        }
        if (row.resolution().equals("REFUND_REQUIRED")) {
            return "REFUNDED".equals(request.status()) ? "REFUNDED" : "REFUND_PENDING";
        }
        if ("DECLINED".equals(request.status())) {
            return "DECLINED";
        }
        return "PAYMENT_PENDING";
    }

    /** Records Booking history only after an accepted Inventory outcome; no allocation pointers are written. */
    void confirm(Row row, HoldResponse hold, UUID booking, Instant acceptedAt) {
        jdbc.sql(
                        "INSERT INTO booking.confirmed_booking(id,checkout_id,hold_id,occurrence_id,confirmed_at) VALUES (:id,:checkout,:hold,:event,:accepted)")
                .param("id", booking)
                .param("checkout", row.id())
                .param("hold", hold.id())
                .param("event", hold.occurrenceId())
                .param("accepted", utc(acceptedAt))
                .update();
        jdbc.sql(
                        "INSERT INTO booking.booked_seat SELECT :booking,occurrence_id,seat_id FROM booking.hold_seat WHERE hold_id=:hold")
                .param("booking", booking)
                .param("hold", hold.id())
                .update();
        resolution(row.id(), "CONFIRMED");
    }

    /** @return complete current checkout state for its published fact; the V12 backfill uses the same mapping */
    CheckoutFactContracts.CheckoutFact fact(UUID checkout) {
        return jdbc.sql(
                        """
                SELECT c.id,h.occurrence_id,(SELECT count(*) FROM booking.checkout_seat s WHERE s.checkout_id=c.id) seats,
                  c.amount_minor,c.currency,c.resolution,b.id booking_id,b.confirmed_at,x.cancelled_at,c.created_at
                FROM booking.checkout c JOIN booking.hold h ON h.id=c.hold_id
                LEFT JOIN booking.confirmed_booking b ON b.checkout_id=c.id
                LEFT JOIN booking.cancellation x ON x.booking_id=b.id
                WHERE c.id=:id
                """)
                .param("id", checkout)
                .query(
                        (r, n) ->
                                new CheckoutFactContracts.CheckoutFact(
                                        r.getObject("id", UUID.class),
                                        r.getObject("occurrence_id", UUID.class),
                                        r.getInt("seats"),
                                        r.getLong("amount_minor"),
                                        r.getString("currency"),
                                        r.getString("resolution"),
                                        r.getObject("booking_id", UUID.class),
                                        instant(r.getObject("confirmed_at", OffsetDateTime.class)),
                                        instant(r.getObject("cancelled_at", OffsetDateTime.class)),
                                        instant(r.getObject("created_at", OffsetDateTime.class))))
                .single();
    }

    private static Instant instant(OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }

    void resolution(UUID checkout, String resolution) {
        jdbc.sql("UPDATE booking.checkout SET resolution=:resolution WHERE id=:id")
                .param("resolution", resolution)
                .param("id", checkout)
                .update();
    }

    void observe(UUID request, PaymentObservation result) {
        jdbc.sql(
                        "UPDATE booking.payment_request SET payment_id=:payment,observed_status=:status,observed_version=:version,observed_at=clock_timestamp(),payment_attention=:attention,refund_id=:refund,last_error=NULL WHERE id=:id")
                .param("payment", result.paymentId())
                .param("status", result.status())
                .param("version", result.version())
                .param("attention", result.actionRequired())
                .param("refund", result.refundId())
                .param("id", request)
                .update();
    }

    void phase(UUID request, String phase, boolean reset) {
        jdbc.sql(
                        "UPDATE booking.payment_request SET phase=:phase"
                                + (reset
                                        ? ",phase_started_at=clock_timestamp(),"
                                                + "next_poll_at=clock_timestamp()+interval '5 seconds',poll_count=0"
                                        : "")
                                + " WHERE id=:id")
                .param("phase", phase)
                .param("id", request)
                .update();
    }

    void refund(UUID request) {
        jdbc.sql(
                        "UPDATE booking.payment_request SET generation=generation+1,action_required=FALSE,payment_attention=FALSE,last_error=NULL,refund_command_id=COALESCE(refund_command_id,:key) WHERE id=:id")
                .param("key", UUID.randomUUID())
                .param("id", request)
                .update();
        phase(request, "REFUND", true);
    }

    /**
     * Attention that only records Booking giving up waiting ({@link #BUDGET_EXHAUSTED} or
     * {@link #STATUS_UNRESOLVED}), as opposed to an inconsistency. An authoritative Payment snapshot answers it.
     */
    static final String BUDGET_EXHAUSTED = "Booking payment coordination budget exhausted";

    static final String STATUS_UNRESOLVED = "Payment status unresolved after %d queries";

    /** @param request a waited-out request whose answer has now arrived; automated progress resumes */
    void clearAttention(UUID request) {
        jdbc.sql("UPDATE booking.payment_request SET action_required=FALSE,last_error=NULL WHERE id=:id")
                .param("id", request)
                .update();
    }

    void attention(UUID request, String reason) {
        jdbc.sql("UPDATE booking.payment_request SET action_required=TRUE,last_error=:reason WHERE id=:id")
                .param("reason", reason)
                .param("id", request)
                .update();
    }

    void backoff(Request request, String reason) {
        int seconds = Math.min(10, 1 << Math.min(4, Math.max(0, request.polls() - 1)));
        jdbc.sql(
                        "UPDATE booking.payment_request SET next_poll_at=clock_timestamp()+make_interval(secs=>:seconds),last_error=:reason WHERE id=:id")
                .param("seconds", seconds)
                .param("reason", reason)
                .param("id", request.id())
                .update();
    }

    /**
     * Locks the checkout before its request, the same order as result application, and skips checkouts another
     * transaction holds; locking the request first deadlocked with the result listener.
     *
     * @return up to 16 aged requests, each pushed five seconds ahead and counted as one status query
     */
    List<UUID> claim() {
        return jdbc.sql(
                        """
                WITH due AS (SELECT r.id FROM booking.checkout c JOIN booking.payment_request r ON r.checkout_id=c.id
                  WHERE r.phase NOT IN ('DONE','INVENTORY') AND NOT r.action_required AND r.next_poll_at<=clock_timestamp()
                  ORDER BY r.next_poll_at LIMIT 16 FOR UPDATE OF c, r SKIP LOCKED)
                UPDATE booking.payment_request r SET poll_count=poll_count+1,next_poll_at=clock_timestamp()+interval '5 seconds'
                FROM due WHERE r.id=due.id RETURNING r.id
                """)
                .query(UUID.class)
                .list();
    }

    private OffsetDateTime utc(Instant value) {
        return value.atOffset(ZoneOffset.UTC);
    }

    record Key(String binding, UUID checkout, UUID request) {}

    record Row(
            UUID id,
            UUID owner,
            UUID hold,
            long amount,
            String currency,
            Instant deadline,
            UUID current,
            String resolution) {}

    record Request(
            UUID id,
            UUID checkout,
            UUID previous,
            UUID payment,
            String phase,
            String status,
            long version,
            Instant observedAt,
            boolean attention,
            boolean paymentAttention,
            UUID refundCommand,
            UUID refund,
            Instant phaseStarted,
            int polls,
            long generation,
            boolean paymentSent,
            boolean refundSent,
            String lastError) {
        /** @return whether the request's attention only records that Booking stopped waiting for an answer */
        boolean waitedOut() {
            return attention
                    && lastError != null
                    && (lastError.equals(BUDGET_EXHAUSTED)
                            || lastError.startsWith(STATUS_UNRESOLVED.substring(0, STATUS_UNRESOLVED.indexOf('%'))));
        }

        CheckoutResponse.PaymentRequest view() {
            return new CheckoutResponse.PaymentRequest(
                    id, previous, payment, phase, status, version, observedAt, attention || paymentAttention, refund);
        }
    }
}
