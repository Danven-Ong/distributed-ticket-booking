package com.danven.messaging;

import org.slf4j.*;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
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
    private final List<QuarantineReplayHandler> handlers;

    /**
     * @param repository quarantine claim and resolution SQL
     * @param tx transaction template whose manager owns the service datasource; handlers join its transaction
     * @param handlers the service's live processing paths, at most one per topic
     */
    public QuarantineReplayService(
            MessagingMaintenanceRepository repository, TransactionTemplate tx, List<QuarantineReplayHandler> handlers) {
        this.repository = repository;
        this.tx = tx;
        this.handlers = List.copyOf(handlers);
    }

    /**
     * Replays at most one requested record.
     *
     * @return the outcome, or empty when nothing was requested
     * @throws RuntimeException an infrastructure failure; the request is kept and retried after the other requests
     */
    public Optional<Outcome> replayNext() {
        MessagingMaintenanceRepository.QuarantinedRecord[] claimed = {null};
        try {
            return tx.execute(
                    s -> {
                        var record = repository.claimReplay();
                        if (record.isEmpty()) {
                            return Optional.<Outcome>empty();
                        }
                        claimed[0] = record.get();
                        var handler = handler(record.get().topic());
                        ScopedValue.where(MessageReceiptService.REPLAYING, true)
                                .run(
                                        () ->
                                                handler.replay(
                                                        record.get().topic(), record.get().key(), record.get().raw()));
                        repository.markReplayed(record.get());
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
        } catch (UnsupportedTopicException unsupported) {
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

    private QuarantineReplayHandler handler(String topic) {
        var matches = handlers.stream().filter(h -> h.supports(topic)).toList();
        if (matches.size() != 1) {
            throw new UnsupportedTopicException("No single replay handler for topic " + topic);
        }
        return matches.getFirst();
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

    private static final class UnsupportedTopicException extends RuntimeException {
        UnsupportedTopicException(String message) {
            super(message);
        }
    }
}
