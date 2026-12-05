package com.danven.messaging;

import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;

/**
 * Bounded retention for messaging history. Published outbox rows go after {@code outboxRetention}; resolved quarantine
 * and resolved parked rows after {@code quarantineRetention}; receipts after {@code receiptRetention}, together with
 * their stream's pruned-through watermark. Receipts must outlive every copy
 * Kafka can still redeliver: workflow topics retain 7 days and roll segments every 7 days, so a record can survive about
 * 14 days. A relay paused past its lease can still re-send later than any window; {@link MessageReceiptService}
 * classifies that copy by the watermark instead.
 */
public class MessagingCleanupService {
    /** Topic retention plus default segment roll plus one day of clock skew and margin. */
    public static final Duration MINIMUM_RECEIPT_RETENTION = Duration.ofDays(15);

    private final MessagingMaintenanceRepository repository;
    private final ParkedMessageRepository parked;
    private final boolean parking;
    private final TransactionTemplate tx;
    private final Settings settings;

    /**
     * @param repository retention SQL over the service's own schema
     * @param parked parking SQL; resolved parked rows are pruned with resolved quarantine, waiting rows never
     * @param tx transaction template whose manager owns the service datasource
     * @param settings validated windows and bounds
     * @throws IllegalStateException receipt cleanup enabled on a schema without a receipt table
     */
    public MessagingCleanupService(
            MessagingMaintenanceRepository repository,
            ParkedMessageRepository parked,
            TransactionTemplate tx,
            Settings settings) {
        this.repository = repository;
        this.parked = parked;
        this.parking = parked.available();
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.settings = settings;
        if (settings.receipts() && !repository.hasTable("receipt")) {
            throw new IllegalStateException(
                    "messaging.cleanup.receipts=true but this service has no messaging.receipt table");
        }
    }

    /**
     * Runs batches per table until one comes back short or the budget is spent; each batch commits on its own, so a
     * failure loses at most the batch in progress.
     *
     * @return rows deleted in this run
     */
    public Result run() {
        long deadline = System.nanoTime() + settings.budget().toNanos();
        int outbox = 0, receipts = 0, quarantine = 0;
        int batch;
        do {
            batch = tx.execute(s -> repository.pruneOutbox(settings.outboxRetention(), settings.batchSize()));
            outbox += batch;
        } while (batch == settings.batchSize() && System.nanoTime() < deadline);
        if (settings.resolvedQuarantine()) {
            do {
                batch =
                        tx.execute(
                                s ->
                                        repository.pruneResolvedQuarantine(
                                                settings.quarantineRetention(), settings.batchSize()));
                quarantine += batch;
            } while (batch == settings.batchSize() && System.nanoTime() < deadline);
            if (parking) {
                do {
                    batch =
                            tx.execute(
                                    s -> parked.pruneResolved(settings.quarantineRetention(), settings.batchSize()));
                    quarantine += batch;
                } while (batch == settings.batchSize() && System.nanoTime() < deadline);
            }
        }
        if (settings.receipts()) {
            do {
                batch =
                        tx.execute(
                                s -> {
                                    var streams =
                                            repository.pruneReceipts(settings.receiptRetention(), settings.batchSize());
                                    repository.advanceWatermarks(streams);
                                    return streams.stream().mapToInt(MessagingMaintenanceRepository.PrunedStream::deleted)
                                            .sum();
                                });
                receipts += batch;
            } while (batch == settings.batchSize() && System.nanoTime() < deadline);
        }
        return new Result(outbox, receipts, quarantine);
    }

    /**
     * Retention windows and bounds, from {@code messaging.cleanup.*}.
     *
     * @param outboxRetention age after publication before an outbox row is deleted
     * @param receiptRetention age after processing before a receipt is deleted; at least
     *     {@link #MINIMUM_RECEIPT_RETENTION}
     * @param receipts whether this service has receipts to prune (false for Reporting)
     * @param quarantineRetention age after resolution before a quarantine row is deleted
     * @param resolvedQuarantine whether resolved quarantine rows are pruned (false for Reporting, whose rebuild would
     *     re-quarantine a pruned poison fact as new)
     * @param batchSize rows per batch transaction, between 1 and 5000
     * @param budget elapsed budget per run, checked between batches
     */
    public record Settings(
            Duration outboxRetention,
            Duration receiptRetention,
            boolean receipts,
            Duration quarantineRetention,
            boolean resolvedQuarantine,
            int batchSize,
            Duration budget) {
        /** Rejects windows that could delete a receipt while Kafka can still redeliver its message. */
        public Settings {
            if (outboxRetention.isNegative() || outboxRetention.isZero()) {
                throw new IllegalArgumentException("messaging.cleanup.outbox-retention must be positive");
            }
            if (quarantineRetention.isNegative() || quarantineRetention.isZero()) {
                throw new IllegalArgumentException("messaging.cleanup.resolved-quarantine-retention must be positive");
            }
            if (receiptRetention.compareTo(MINIMUM_RECEIPT_RETENTION) < 0) {
                throw new IllegalArgumentException("messaging.cleanup.receipt-retention must be at least P15D");
            }
            if (batchSize < 1 || batchSize > 5000 || budget.isNegative() || budget.isZero()) {
                throw new IllegalArgumentException("Cleanup batch must be 1-5000 rows with a positive budget");
            }
        }
    }

    /**
     * @param outbox published outbox rows deleted
     * @param receipts receipts deleted
     * @param quarantine resolved quarantine and resolved parked rows deleted
     */
    public record Result(int outbox, int receipts, int quarantine) {
        /** @return whether anything was deleted */
        public boolean any() {
            return outbox + receipts + quarantine > 0;
        }
    }
}
