package com.danven.messaging;

import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Map;
import java.util.UUID;

/**
 * Stages outgoing messages inside the caller's business transaction and serves the relay's claim/acknowledge cycle.
 * A message is claimable only after every earlier sequence on its stream and aggregate is published, so one relay
 * publishes in sequence order. Across instances, a relay that pauses past its lease can still send a late duplicate
 * after a successor has published newer sequences; consumers must tolerate that (receipts, versions).
 */
public class OutboxService implements OutboxStore {
    private final MessagingRepository repository;
    private final TransactionTemplate tx;

    /**
     * @param repository messaging SQL over the service's own schema
     * @param tx transaction template whose manager owns the service datasource
     */
    public OutboxService(MessagingRepository repository, TransactionTemplate tx) {
        this.repository = repository;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
    }

    /**
     * @param stream stream type
     * @param aggregate stream identity
     * @return next contiguous sequence; the row lock is held until the caller's transaction ends
     */
    public long nextSequence(String stream, UUID aggregate) {
        return repository.nextSequence(stream, aggregate);
    }

    /**
     * Stages one message inside the caller's business transaction.
     *
     * @param id stable outgoing message identity
     * @param stream stream type
     * @param aggregate routing identity and Kafka key
     * @param sequence contiguous positive sequence within the stream
     * @param topic destination topic
     * @param body serialized immutable message, sent byte-for-byte
     */
    public void enqueue(UUID id, String stream, UUID aggregate, long sequence, String topic, String body) {
        repository.enqueue(id, stream, aggregate, sequence, topic, body);
        if (CrashPoints.armed() && TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void beforeCommit(boolean readOnly) {
                            CrashPoints.reach("outbox.before-commit", topic, id);
                        }

                        @Override
                        public void afterCommit() {
                            CrashPoints.reach("outbox.after-commit", topic, id);
                        }
                    });
        }
    }

    /**
     * @return one earliest-per-stream message under a 30-second expiring, fenced lease, or null
     */
    @Override
    public OutboxDelivery claim() {
        return tx.execute(s -> repository.claim(UUID.randomUUID()));
    }

    /**
     * @param work original lease; obsolete workers cannot acknowledge replacement leases
     */
    @Override
    public void published(OutboxDelivery work) {
        repository.published(work);
    }

    /**
     * @param work failed delivery; preserve its identity and defer publication
     */
    @Override
    public void failed(OutboxDelivery work) {
        repository.failed(work);
    }

    @Override
    public Map<String, Object> diagnostics() {
        return repository.diagnostics();
    }
}
