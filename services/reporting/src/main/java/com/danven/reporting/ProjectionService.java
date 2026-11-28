package com.danven.reporting;

import com.danven.reporting.ProjectionRepository.Stored;
import com.danven.reporting.messaging.InvalidFactException;
import com.danven.reporting.messaging.ReportingFactContracts.CheckoutFactMessage;
import com.danven.reporting.messaging.ReportingFactContracts.FactMessage;
import com.danven.reporting.messaging.ReportingFactContracts.PaymentFactMessage;

import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Applies one fact to its projection in one transaction, keeping the highest version per aggregate. Facts are complete
 * states, so a missing earlier version never blocks a later one.
 */
@Service
public class ProjectionService {
    private final ProjectionRepository projections;
    private final SourceStatusRepository status;
    private final TransactionTemplate tx;

    ProjectionService(ProjectionRepository projections, SourceStatusRepository status, TransactionTemplate tx) {
        this.projections = projections;
        this.status = status;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
    }

    /**
     * Stores the fact if it is newer, otherwise classifies it against the locked stored row; the source status row
     * commits with the same transaction.
     *
     * @param message validated fact
     * @param raw original record bytes; their SHA-256 fingerprint detects different content at the same version
     * @return applied, duplicate or stale
     * @throws InvalidFactException same version with different bytes, or a newer version that changes an immutable
     *     field; nothing is committed
     */
    public ProjectionOutcome apply(FactMessage message, byte[] raw) {
        String hash = HexFormat.of().formatHex(sha256(raw));
        return tx.execute(
                s -> {
                    ProjectionOutcome outcome =
                            switch (message) {
                                case CheckoutFactMessage m ->
                                        projections.upsertCheckout(m, hash)
                                                ? ProjectionOutcome.APPLIED
                                                : classify(projections.lockCheckout(m), m, hash);
                                case PaymentFactMessage m ->
                                        projections.upsertPayment(m, hash)
                                                ? ProjectionOutcome.APPLIED
                                                : classify(projections.lockPayment(m), m, hash);
                            };
                    status.recordProcessed(message.source(), outcome, message.occurredAt());
                    return outcome;
                });
    }

    private static ProjectionOutcome classify(Stored stored, FactMessage message, String hash) {
        if (stored.version() > message.sequence()) {
            return ProjectionOutcome.STALE;
        }
        if (stored.version() == message.sequence()) {
            if (stored.bodyHash().equals(hash)) {
                return ProjectionOutcome.DUPLICATE;
            }
            throw new InvalidFactException("Different content at an applied fact version");
        }
        if (!stored.immutableMatches()) {
            throw new InvalidFactException("Newer fact changes an immutable field");
        }
        throw new IllegalStateException("Fenced upsert skipped a newer fact");
    }

    private static byte[] sha256(byte[] raw) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(raw);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
