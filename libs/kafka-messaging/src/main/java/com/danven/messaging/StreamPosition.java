package com.danven.messaging;

/**
 * A consumer's locked progress on one source stream.
 *
 * @param sequence highest applied sequence; never pruned, so an old sequence can never apply twice
 * @param receiptsPrunedThrough highest sequence whose receipt cleanup has deleted
 * @param legacyThrough applied sequence when stream identities were added to receipts; receipts at or below it have no
 *     stream identity and are never pruned, so a different message there is always a conflict
 */
public record StreamPosition(long sequence, long receiptsPrunedThrough, long legacyThrough) {
    /**
     * @param old an already applied sequence
     * @return whether its receipt may have been pruned, so an unknown message there is a late duplicate, not a conflict
     */
    public boolean mayHavePrunedReceipt(long old) {
        return old > legacyThrough && old <= receiptsPrunedThrough;
    }
}
