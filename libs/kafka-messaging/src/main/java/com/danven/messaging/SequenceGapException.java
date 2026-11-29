package com.danven.messaging;

/** A future sequence must wait for its predecessor; the record is retried without acknowledging its offset. */
public final class SequenceGapException extends RuntimeException {
    public SequenceGapException() {
        super("Missing predecessor sequence");
    }
}
