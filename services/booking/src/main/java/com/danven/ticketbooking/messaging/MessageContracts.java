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
     * @param type CatalogPublished or CatalogInstallationResult
     * @param schemaVersion supported major wire version, currently one
     * @param producer expected topic writer; topic ACLs establish trust
     * @param aggregateType occurrence in this stage
     * @param aggregateId occurrence identity and Kafka routing key
     * @param sequence contiguous positive sequence in this producer's occurrence stream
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
     */
    public record Payload(long catalogVersion, String contentHash, Catalog catalog, String outcome, String reason) {}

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
