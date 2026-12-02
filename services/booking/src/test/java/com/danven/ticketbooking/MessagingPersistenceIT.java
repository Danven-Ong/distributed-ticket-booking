package com.danven.ticketbooking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.OutboxService;
import com.danven.ticketbooking.messaging.MessagingService;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.UUID;

/** Real PostgreSQL failure windows, without a running relay competing for fixture leases. */
@SpringBootTest(properties = {"payment.worker.enabled=false", "messaging.enabled=false"})
@Import(TestcontainersConfiguration.class)
class MessagingPersistenceIT {
    @Autowired JdbcTemplate db;
    @Autowired MessagingService messages;
    @Autowired OutboxService outbox;
    @Autowired TransactionTemplate tx;

    @Test
    void expiredClaimIsFencedAndCannotSkipAnEarlierAggregateMessage() {
        UUID aggregate = UUID.randomUUID();
        try {
            tx.executeWithoutResult(
                    s -> {
                        messages.enqueue(message(aggregate, 1), "fixture");
                        messages.enqueue(message(aggregate, 2), "fixture");
                    });
            var old = outbox.claim();
            assertThat(old).isNotNull();
            assertThat(outbox.claim()).isNull();
            db.update(
                    "UPDATE messaging.outbox SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?",
                    old.id());
            var replacement = outbox.claim();
            assertThat(replacement.id()).isEqualTo(old.id());
            outbox.published(old);
            assertThat(
                            db.queryForObject(
                                    "SELECT published_at IS NULL FROM messaging.outbox WHERE id=?",
                                    Boolean.class,
                                    old.id()))
                    .isTrue();
            assertThat(outbox.claim()).isNull();
            outbox.published(replacement);
            var second = outbox.claim();
            assertThat(second.id()).isNotEqualTo(old.id());
            outbox.published(second);
        } finally {
            db.update("DELETE FROM messaging.outbox WHERE aggregate_id=?", aggregate);
        }
    }

    @Test
    void projectionFactsNeverDelayEarlierQueuedCoordinationMessages() {
        UUID checkout = UUID.randomUUID(), aggregate = UUID.randomUUID();
        try {
            // The fact is older, as after a large backfill, yet the coordination message is claimed first.
            tx.executeWithoutResult(
                    s -> db.update(
                            "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body,created_at)"
                                    + " VALUES (?,'checkout-facts',?,1,'booking.facts.v1','{}',clock_timestamp()-interval '1 hour')",
                            UUID.randomUUID(),
                            checkout));
            tx.executeWithoutResult(s -> messages.enqueue(message(aggregate, 1), "fixture"));
            var first = outbox.claim();
            assertThat(first.aggregate()).isEqualTo(aggregate);
            outbox.published(first);
            var second = outbox.claim();
            assertThat(second.aggregate()).isEqualTo(checkout);
            assertThat(second.topic()).isEqualTo("booking.facts.v1");
            outbox.published(second);
        } finally {
            db.update("DELETE FROM messaging.outbox WHERE aggregate_id IN (?,?)", checkout, aggregate);
        }
    }

    @Test
    void poisonAndDiagnosticCommitTogetherAndPublicationFailureRetainsBoth() {
        String topic = "fixture-" + UUID.randomUUID();
        db.execute(
                "CREATE FUNCTION messaging.fail_diagnostic() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.topic='messaging.quarantine.v1' THEN RAISE EXCEPTION 'diagnostic-write-failed'; END IF; RETURN NEW; END $$");
        db.execute(
                "CREATE TRIGGER fail_diagnostic BEFORE INSERT ON messaging.outbox FOR EACH ROW EXECUTE FUNCTION messaging.fail_diagnostic()");
        try {
            assertThatThrownBy(() -> messages.quarantine(topic, 0, 1, "key", new byte[] {1, 2, 3}, "unsupported"))
                    .hasMessageContaining("diagnostic-write-failed");
            assertThat(
                            db.queryForObject(
                                    "SELECT count(*) FROM messaging.quarantine WHERE topic=?", Integer.class, topic))
                    .isZero();
        } finally {
            db.execute("DROP TRIGGER fail_diagnostic ON messaging.outbox");
            db.execute("DROP FUNCTION messaging.fail_diagnostic()");
        }
        messages.quarantine(topic, 0, 1, "key", new byte[] {1, 2, 3}, "unsupported");
        var work = outbox.claim();
        assertThat(work.topic()).isEqualTo("messaging.quarantine.v1");
        outbox.failed(work);
        assertThat(db.queryForObject("SELECT raw_body FROM messaging.quarantine WHERE topic=?", byte[].class, topic))
                .containsExactly(1, 2, 3);
        assertThat(
                        db.queryForObject(
                                "SELECT published_at IS NULL FROM messaging.outbox WHERE id=?",
                                Boolean.class,
                                work.id()))
                .isTrue();
        messages.quarantine(topic, 0, 1, "key", new byte[] {1, 2, 3}, "unsupported");
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.outbox WHERE id=?", Integer.class, work.id()))
                .isEqualTo(1);
        db.update("DELETE FROM messaging.outbox WHERE id=?", work.id());
        db.update("DELETE FROM messaging.quarantine WHERE topic=?", topic);
    }

    private Message message(UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        return new Message(
                id,
                id,
                "Fixture",
                1,
                "booking",
                "occurrence",
                aggregate,
                sequence,
                id,
                id,
                Instant.now(),
                new Payload(1, "0".repeat(64), null, null, null));
    }
}
