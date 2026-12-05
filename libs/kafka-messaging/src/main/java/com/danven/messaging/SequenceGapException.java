package com.danven.messaging;

import java.util.UUID;

/**
 * A future sequence must wait for its predecessor. The record is retried without acknowledging its offset, or parked by
 * {@link StreamParkingService} once the gap has outlived its grace period.
 */
public final class SequenceGapException extends RuntimeException {
    private final transient Gap gap;

    /**
     * @param gap the waiting message and the stream it belongs to
     */
    public SequenceGapException(Gap gap) {
        super("Missing predecessor sequence");
        this.gap = gap;
    }

    /** @return the waiting message and its stream */
    public Gap gap() {
        return gap;
    }

    /**
     * A message that arrived before its predecessor.
     *
     * @param messageId validated message identity
     * @param hash exact-byte fingerprint
     * @param source scoped source stream
     * @param aggregate source aggregate
     * @param sequence the waiting sequence
     * @param applied the stream's applied sequence when the gap was seen
     */
    public record Gap(UUID messageId, String hash, String source, UUID aggregate, long sequence, long applied) {}
}
