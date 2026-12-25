package com.danven.messaging;

import com.danven.messaging.telemetry.MessageTracing;
import org.slf4j.*;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Replays operator-requested quarantine rows through the service's own live processing path. The claim, the replayed
 * effect and the {@code REPLAYED} resolution commit in one transaction, so a record is either applied and resolved or
 * neither. A record that still fails is rolled back and its reason recorded separately; it stays unresolved. A
 * replay behaves like a late delivery: receipts make an applied record an exact duplicate, stream order refuses a
 * record whose predecessor is missing, and domain rules decide from current database time.
 */
public class QuarantineReplayService {
    private static final Logger log = LoggerFactory.getLogger(QuarantineReplayService.class);
    private final MessagingMaintenanceRepository repository;
    private final TransactionTemplate tx;
    private final ReplayHandlers handlers;
    private final MessageTracing tracing;

    /**
     * @param repository quarantine claim and resolution SQL
     * @param tx transaction template whose manager owns the service datasource; handlers join its transaction
     * @param handlers the service's live processing paths, at most one per topic
     */
    public QuarantineReplayService(
            MessagingMaintenanceRepository repository, TransactionTemplate tx, List<QuarantineReplayHandler> handlers) {
        this(repository, tx, handlers, MessageTracing.noop());
    }

    /**
     * @param repository quarantine claim and resolution SQL
     * @param tx transaction template whose manager owns the service datasource; handlers join its transaction
     * @param handlers the service's live processing paths, at most one per topic
     * @param tracing each replay runs in a new trace linked to the span that quarantined the record
     */
    public QuarantineReplayService(
            MessagingMaintenanceRepository repository,
            TransactionTemplate tx,
            List<QuarantineReplayHandler> handlers,
            MessageTracing tracing) {
        this.tracing = tracing;
        this.repository = repository;
        this.tx = tx;
        this.handlers = new ReplayHandlers(handlers);
    }

    /**
     * Replays at most one requested record.
     *
     * @return the outcome, or empty when nothing was requested
     * @throws RuntimeException an infrastructure failure; the request is kept and retried after the other requests
     */
    public Optional<Outcome> replayNext() {
        return replayNext(() -> {});
    }

    /**
     * Replays at most one requested record.
     *
     * @param onClaimed called once a record is claimed, before it is replayed; a worker starts its pass span here
     * @return the outcome, or empty when nothing was requested
     * @throws RuntimeException an infrastructure failure; the request is kept and retried after the other requests
     */
    public Optional<Outcome> replayNext(Runnable onClaimed) {
        MessagingMaintenanceRepository.QuarantinedRecord[] claimed = {null};
        try {
            return tx.execute(
                    s -> {
                        var record = repository.claimReplay();
                        if (record.isEmpty()) {
                            return Optional.<Outcome>empty();
                        }
                        claimed[0] = record.get();
                        onClaimed.run();
                        var handler = handlers.forTopic(record.get().topic());
                        var r = record.get();
                        tracing.runLinked(
                                r.topic() + " replay",
                                MessageTracing.Kind.CONSUMER,
                                r.traceParent(),
                                Map.of(
                                        "messaging.system", "kafka",
                                        "messaging.destination.name", r.topic(),
                                        "messaging.operation", "quarantine-replay"),
                                () -> {
                                    ScopedValue.where(MessageReceiptService.REPLAYING, true)
                                            .run(() -> handler.replay(r.topic(), r.key(), r.raw()));
                                    repository.markReplayed(r);
                                });
                        log.info(
                                "Quarantined record replayed topic={} partition={} offset={}",
                                record.get().topic(),
                                record.get().partition(),
                                record.get().offset());
                        return Optional.of(Outcome.REPLAYED);
                    });
        } catch (InvalidMessageException invalid) {
            return Optional.of(refuse(claimed[0], Outcome.INVALID, invalid.getMessage()));
        } catch (SequenceGapException gap) {
            return Optional.of(refuse(claimed[0], Outcome.PREDECESSOR_MISSING, "predecessor missing; replay it first"));
        } catch (ReplayHandlers.UnsupportedTopicException unsupported) {
            return Optional.of(refuse(claimed[0], Outcome.INVALID, unsupported.getMessage()));
        } catch (RuntimeException failure) {
            postpone(claimed[0], failure);
            throw failure;
        }
    }

    /** Moves a failed request behind the others, so one record that keeps failing cannot block every later replay. */
    private void postpone(MessagingMaintenanceRepository.QuarantinedRecord record, RuntimeException failure) {
        if (record == null) {
            return;
        }
        log.warn(
                "Quarantine replay failed, request kept topic={} partition={} offset={} error={}",
                record.topic(),
                record.partition(),
                record.offset(),
                failure.getClass().getSimpleName());
        try {
            tx.executeWithoutResult(s -> repository.postponeReplay(record));
        } catch (RuntimeException unavailable) {
            failure.addSuppressed(unavailable);
        }
    }

    private Outcome refuse(MessagingMaintenanceRepository.QuarantinedRecord record, Outcome outcome, String reason) {
        tx.executeWithoutResult(s -> repository.recordReplayError(record, reason));
        log.warn(
                "Quarantine replay refused topic={} partition={} offset={} reason={}",
                record.topic(),
                record.partition(),
                record.offset(),
                reason);
        return outcome;
    }

    /** Result of one replay attempt. */
    public enum Outcome {
        /** Applied, or already applied, and resolved {@code REPLAYED}. */
        REPLAYED,
        /** Still invalid or conflicting; unresolved with {@code replay_error}. */
        INVALID,
        /** Its predecessor is not applied yet; unresolved with {@code replay_error}. */
        PREDECESSOR_MISSING
    }
}
