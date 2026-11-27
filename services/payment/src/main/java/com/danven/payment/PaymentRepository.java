package com.danven.payment;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Payment-owned SQL and row mapping. PaymentService owns transaction boundaries and all business decisions. */
@Repository
class PaymentRepository {
    private final JdbcClient jdbc;

    PaymentRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void limitWaits() {
        jdbc.sql("SET LOCAL lock_timeout='2s'").update();
        jdbc.sql("SET LOCAL statement_timeout='5s'").update();
    }

    Instant now() {
        return jdbc.sql("SELECT clock_timestamp()")
                .query((rs, row) -> rs.getObject(1, OffsetDateTime.class).toInstant())
                .single();
    }

    /** A provisional key and its completed mapping commit in the caller's single transaction. */
    Command claimCommand(String client, String operation, String key, String binding) {
        jdbc.sql(
                        """
                INSERT INTO payment.command(client_id,operation,request_key,binding)
                VALUES (:client,:op,:key,:binding) ON CONFLICT DO NOTHING
                """)
                .param("client", client)
                .param("op", operation)
                .param("key", key)
                .param("binding", binding)
                .update();
        return jdbc.sql(
                        """
                SELECT binding,payment_id FROM payment.command
                WHERE client_id=:client AND operation=:op AND request_key=:key FOR UPDATE
                """)
                .param("client", client)
                .param("op", operation)
                .param("key", key)
                .query((rs, row) -> new Command(rs.getString(1), rs.getObject(2, UUID.class)))
                .single();
    }

    void bindCommand(String client, String operation, String key, UUID payment) {
        jdbc.sql(
                        """
                UPDATE payment.command SET payment_id=:payment
                WHERE client_id=:client AND operation=:op AND request_key=:key
                """)
                .param("payment", payment)
                .param("client", client)
                .param("op", operation)
                .param("key", key)
                .update();
    }

    void initializeCheckout(String client, UUID checkout, long amount, String currency, Instant deadline) {
        jdbc.sql(
                        """
                INSERT INTO payment.checkout(client_id,checkout_id,amount_minor,currency,hold_deadline)
                VALUES (:client,:id,:amount,:currency,:deadline) ON CONFLICT DO NOTHING
                """)
                .param("client", client)
                .param("id", checkout)
                .param("amount", amount)
                .param("currency", currency)
                .param("deadline", deadline.atOffset(ZoneOffset.UTC))
                .update();
    }

    Optional<Group> group(String client, UUID checkout, boolean lock) {
        return jdbc.sql(
                        "SELECT * FROM payment.checkout WHERE client_id=:client AND checkout_id=:checkout"
                                + (lock ? " FOR UPDATE" : ""))
                .param("client", client)
                .param("checkout", checkout)
                .query(
                        (rs, row) ->
                                new Group(
                                        rs.getLong("amount_minor"),
                                        rs.getString("currency"),
                                        rs.getObject("hold_deadline", OffsetDateTime.class).toInstant(),
                                        rs.getObject("current_payment_id", UUID.class)))
                .optional();
    }

    Optional<PaymentView> find(String client, UUID id) {
        return jdbc.sql(
                        """
                SELECT a.*,c.amount_minor,c.currency,c.hold_deadline,r.id AS refund_id
                FROM payment.attempt a JOIN payment.checkout c USING(client_id,checkout_id)
                LEFT JOIN payment.refund r ON r.payment_id=a.id WHERE a.id=:id AND a.client_id=:client
                """)
                .param("id", id)
                .param("client", client)
                .query(
                        (rs, row) ->
                                new PaymentView(
                                        rs.getObject("checkout_id", UUID.class),
                                        id,
                                        rs.getObject("previous_payment_id", UUID.class),
                                        rs.getLong("amount_minor"),
                                        rs.getString("currency"),
                                        rs.getObject("hold_deadline", OffsetDateTime.class).toInstant(),
                                        rs.getString("status"),
                                        rs.getLong("version"),
                                        rs.getBoolean("action_required"),
                                        rs.getObject("refund_id", UUID.class)))
                .optional();
    }

    Optional<UUID> initial(String client, UUID checkout) {
        return jdbc.sql(
                        """
                SELECT id FROM payment.attempt
                WHERE client_id=:client AND checkout_id=:checkout AND previous_payment_id IS NULL
                """)
                .param("client", client)
                .param("checkout", checkout)
                .query(UUID.class)
                .optional();
    }

    Optional<UUID> successor(UUID previous) {
        return jdbc.sql("SELECT id FROM payment.attempt WHERE previous_payment_id=:id")
                .param("id", previous)
                .query(UUID.class)
                .optional();
    }

    void createAttempt(UUID id, String client, UUID checkout, UUID previous) {
        jdbc.sql(
                        """
                INSERT INTO payment.attempt(id,client_id,checkout_id,previous_payment_id)
                VALUES (:id,:client,:checkout,:previous)
                """)
                .param("id", id)
                .param("client", client)
                .param("checkout", checkout)
                .param("previous", previous)
                .update();
        jdbc.sql(
                        """
                UPDATE payment.checkout SET current_payment_id=:payment
                WHERE client_id=:client AND checkout_id=:checkout
                """)
                .param("payment", id)
                .param("client", client)
                .param("checkout", checkout)
                .update();
    }

    void createRefund(UUID refund, UUID payment) {
        jdbc.sql("INSERT INTO payment.refund(id,payment_id) VALUES (:id,:payment)")
                .param("id", refund)
                .param("payment", payment)
                .update();
    }

    /** A durable lease ends on time; the row lock ends at transaction commit before provider HTTP. */
    List<UUID> claim() {
        return jdbc.sql(
                        """
                WITH due AS (SELECT id FROM payment.attempt WHERE status IN ('PENDING','REFUND_PENDING') AND NOT action_required
                  AND next_poll_at<=clock_timestamp() ORDER BY next_poll_at LIMIT 1 FOR UPDATE SKIP LOCKED)
                UPDATE payment.attempt a SET poll_count=poll_count+1,next_poll_at=clock_timestamp()+interval '5 seconds'
                FROM due WHERE a.id=due.id RETURNING a.id
                """)
                .query(UUID.class)
                .list();
    }

    Optional<String> clientFor(UUID payment) {
        return jdbc.sql("SELECT client_id FROM payment.attempt WHERE id=:id")
                .param("id", payment)
                .query(String.class)
                .optional();
    }

    Phase phase(UUID id) {
        return jdbc.sql("SELECT phase_started_at,poll_count FROM payment.attempt WHERE id=:id")
                .param("id", id)
                .query((rs, row) -> new Phase(rs.getObject(1, OffsetDateTime.class).toInstant(), rs.getInt(2)))
                .single();
    }

    void backoff(UUID id, int seconds, String reason) {
        jdbc.sql(
                        "UPDATE payment.attempt SET next_poll_at=clock_timestamp()+make_interval(secs=>:seconds),last_error=:error WHERE id=:id")
                .param("seconds", seconds)
                .param("error", reason)
                .param("id", id)
                .update();
    }

    void transition(UUID id, String status, boolean newPhase) {
        jdbc.sql(
                        "UPDATE payment.attempt SET status=:status,version=version+1,last_error=NULL,action_required=FALSE"
                                + (newPhase
                                        ? ",phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp(),poll_count=0"
                                        : "")
                                + " WHERE id=:id")
                .param("status", status)
                .param("id", id)
                .update();
    }

    void attention(UUID id, String reason) {
        jdbc.sql("UPDATE payment.attempt SET action_required=TRUE,version=version+1,last_error=:error WHERE id=:id")
                .param("error", reason)
                .param("id", id)
                .update();
    }

    /** Serializes concurrent commands and status queries sharing one operation ID until the caller commits. */
    void lockOperation(UUID operation) {
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:id,0))")
                .param("id", operation.toString())
                .query()
                .listOfRows();
    }

    Optional<Operation> operation(UUID id) {
        return jdbc.sql(
                        """
                SELECT client_id,checkout_id,kind,binding,outcome,reason,payment_id
                FROM payment.operation WHERE id=:id
                """)
                .param("id", id)
                .query(
                        (rs, row) ->
                                new Operation(
                                        rs.getString(1),
                                        rs.getObject(2, UUID.class),
                                        rs.getString(3),
                                        rs.getString(4),
                                        rs.getString(5),
                                        rs.getString(6),
                                        rs.getObject(7, UUID.class)))
                .optional();
    }

    /** Durable immutable outcome; a trigger rejects later updates. */
    void saveOperation(UUID id, Operation outcome) {
        jdbc.sql(
                        """
                INSERT INTO payment.operation(id,client_id,checkout_id,kind,binding,outcome,reason,payment_id)
                VALUES (:id,:client,:checkout,:kind,:binding,:outcome,:reason,:payment)
                """)
                .param("id", id)
                .param("client", outcome.client())
                .param("checkout", outcome.checkout())
                .param("kind", outcome.kind())
                .param("binding", outcome.binding())
                .param("outcome", outcome.outcome())
                .param("reason", outcome.reason())
                .param("payment", outcome.payment())
                .update();
    }

    /** Read-only lookup of an accepted command key, including work created through the HTTP adapter. */
    Optional<Command> acceptedCommand(String client, String key) {
        return jdbc.sql(
                        """
                SELECT operation,payment_id FROM payment.command
                WHERE client_id=:client AND request_key=:key AND payment_id IS NOT NULL
                ORDER BY operation LIMIT 1
                """)
                .param("client", client)
                .param("key", key)
                .query((rs, row) -> new Command(rs.getString(1), rs.getObject(2, UUID.class)))
                .optional();
    }

    /** @return the diagnostic recorded when automatic recovery stopped, otherwise empty */
    Optional<String> attentionReason(UUID payment) {
        return jdbc.sql("SELECT last_error FROM payment.attempt WHERE id=:id AND action_required")
                .param("id", payment)
                .query(String.class)
                .optional();
    }

    /** @param binding stored command binding, or the operation name for {@link #acceptedCommand} */
    record Command(String binding, UUID payment) {}

    record Operation(
            String client,
            UUID checkout,
            String kind,
            String binding,
            String outcome,
            String reason,
            UUID payment) {}

    record Group(long amount, String currency, Instant deadline, UUID current) {}

    record Phase(Instant started, int polls) {}
}
