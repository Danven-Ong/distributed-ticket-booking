package com.danven.ticketbooking.messaging;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Version-one wire records only; these are not shared database entities. */
public final class MessageContracts {
    private MessageContracts() {}

    /**
     * Canonical snapshot; its serialized UTF-8 bytes determine the content hash.
     *
     * @param occurrenceId stable Catalog occurrence identity
     * @param version positive publication version
     * @param title frozen display title
     * @param venue frozen venue
     * @param startsAt UTC event start at database microsecond precision
     * @param currency SGD
     * @param maximumSeats all-or-nothing request limit, currently six
     * @param holdSeconds maximum hold duration, currently 300 seconds
     * @param seats nonempty membership sorted by canonical UUID text
     */
    public record Catalog(
            UUID occurrenceId,
            long version,
            String title,
            String venue,
            Instant startsAt,
            String currency,
            int maximumSeats,
            int holdSeconds,
            List<Seat> seats) {}

    /**
     * @param id occurrence-scoped immutable seat identity
     * @param label nonempty display label, unique within the occurrence
     * @param priceMinor nonnegative price in SGD cents
     */
    public record Seat(UUID id, String label, long priceMinor) {}

    /**
     * Versioned transport envelope; retries preserve its bytes and identity.
     *
     * @param messageId identity of this message
     * @param operationId stable requested business action
     * @param type versioned Catalog or allocation command/result name
     * @param schemaVersion supported major wire version, currently one
     * @param producer expected topic writer; topic ACLs establish trust
     * @param aggregateType occurrence, hold or checkout stream
     * @param aggregateId domain stream identity and Kafka routing key
     * @param sequence contiguous positive source sequence within the scoped stream
     * @param correlationId original publication operation
     * @param causationId immediately preceding message, or self for the initial publication
     * @param occurredAt source database creation/decision time
     * @param payload publication or installation outcome
     */
    public record Message(
            UUID messageId,
            UUID operationId,
            String type,
            int schemaVersion,
            String producer,
            String aggregateType,
            UUID aggregateId,
            long sequence,
            UUID correlationId,
            UUID causationId,
            Instant occurredAt,
            Payload payload) {}

    /**
     * @param catalogVersion exact publication version
     * @param contentHash SHA-256 of the canonical snapshot, lowercase hex
     * @param catalog full snapshot for publication; null for a result
     * @param outcome null for publication; ACCEPTED or REJECTED for a result
     * @param reason stable rejection code, or null on success
     * @param allocation allocation binding for workflow messages; omitted from Catalog messages
     */
    public record Payload(
            long catalogVersion,
            String contentHash,
            Catalog catalog,
            String outcome,
            String reason,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    Allocation allocation) {
        public Payload(long catalogVersion, String contentHash, Catalog catalog, String outcome, String reason) {
            this(catalogVersion, contentHash, catalog, outcome, reason, null);
        }
    }

    /**
     * Immutable allocation command/result binding; retries preserve all original fields.
     *
     * @param ownerId principal authenticated by Booking
     * @param occurrenceId installed performance
     * @param holdId globally stable hold/request identity
     * @param checkoutId purchase stream, null for hold work
     * @param bookingId prospective or original booking, null for hold work
     * @param paymentId succeeded financial identity, null for hold work
     * @param seatIds immutable requested membership, one to six distinct seats
     * @param requestedAt original Booking database time, never refreshed by retry
     * @param deadline original Inventory hold deadline, null before allocation
     * @param targetOperationId original operation for status queries, otherwise null
     * @param hold authoritative observation in results, otherwise null
     * @param decidedAt Inventory database decision time, null in commands
     */
    public record Allocation(
            UUID ownerId,
            UUID occurrenceId,
            UUID holdId,
            UUID checkoutId,
            UUID bookingId,
            UUID paymentId,
            List<UUID> seatIds,
            Instant requestedAt,
            Instant deadline,
            UUID targetOperationId,
            HoldView hold,
            Instant decidedAt) {}

    /**
     * Authoritative observation; later expiry/release may change lifecycle without changing purchase terms.
     *
     * @param id original hold identity
     * @param ownerId trusted owning account
     * @param occurrenceId performance containing the seats
     * @param seatIds immutable membership
     * @param status ACTIVE, EXPIRED, RELEASED, CONFIRMED or CANCELLED
     * @param createdAt Inventory allocation time after locks
     * @param expiresAt exclusive, immutable deadline
     * @param catalogVersion installed publication version
     * @param contentHash installed snapshot SHA-256
     * @param prices frozen seat prices in SGD cents
     * @param asOf Inventory database observation time
     */
    public record HoldView(
            UUID id,
            UUID ownerId,
            UUID occurrenceId,
            List<UUID> seatIds,
            String status,
            Instant createdAt,
            Instant expiresAt,
            long catalogVersion,
            String contentHash,
            List<Price> prices,
            Instant asOf) {}

    /**
     * Frozen purchase price.
     *
     * @param seatId immutable occurrence-scoped seat identity
     * @param priceMinor nonnegative SGD cents
     */
    public record Price(UUID seatId, long priceMinor) {}

    /**
     * @param value exact canonical UTF-8 text
     * @return lowercase SHA-256 hex
     */
    public static String hash(String value) {
        try {
            return HexFormat.of()
                    .formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Explicit contract rejection; persistence and infrastructure exceptions must remain retryable. */
    public static final class Invalid extends RuntimeException {
        public Invalid(String reason) {
            super(reason);
        }
    }

    /** A future sequence must wait for its predecessor, without acknowledging its offset. */
    public static final class Gap extends RuntimeException {}
}
