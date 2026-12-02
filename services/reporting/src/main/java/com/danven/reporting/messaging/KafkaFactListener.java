package com.danven.reporting.messaging;

import com.danven.messaging.InvalidMessageException;
import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.QuarantineReplayHandler;
import com.danven.reporting.ProjectionService;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Projects each fact record, or durably quarantines it. Returning permits Spring to commit the source offset, so an
 * offset advances only after the projection or quarantine transaction has committed.
 */
@Component
public class KafkaFactListener implements QuarantineReplayHandler {
    private static final Logger log = LoggerFactory.getLogger(KafkaFactListener.class);
    private final FactMessageReader reader;
    private final ProjectionService projections;
    private final MessageReceiptService quarantine;

    /**
     * @param reader v1 contract validation
     * @param projections version-fenced apply
     * @param quarantine shared quarantine storage and diagnostic outbox
     */
    public KafkaFactListener(FactMessageReader reader, ProjectionService projections, MessageReceiptService quarantine) {
        this.reader = reader;
        this.projections = projections;
        this.quarantine = quarantine;
    }

    /**
     * @param record original key, bytes and source coordinates
     * @throws RuntimeException failed database work, including failed quarantine, reaches the container for retry
     */
    @KafkaListener(
            id = "reporting-fact-listener",
            groupId = "${messaging.group}",
            topics = {ReportingFactContracts.CHECKOUT_TOPIC, ReportingFactContracts.PAYMENT_TOPIC},
            autoStartup = "${reporting.projector.enabled:true}")
    public void receive(ConsumerRecord<String, byte[]> record) {
        try {
            process(record.topic(), record.key(), record.value());
        } catch (InvalidMessageException invalid) {
            quarantine.quarantine(
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    record.value(),
                    invalid.getMessage());
            log.warn(
                    "Kafka record quarantined topic={} partition={} offset={} reason={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    invalid.getMessage());
        }
    }

    @Override
    public boolean supports(String topic) {
        return ReportingFactContracts.CHECKOUT_TOPIC.equals(topic) || ReportingFactContracts.PAYMENT_TOPIC.equals(topic);
    }

    /** Replays through the version fence: a stale or already stored version is ignored, never re-applied. */
    @Override
    public void replay(String topic, String key, byte[] raw) {
        process(topic, key, raw);
    }

    private void process(String topic, String key, byte[] raw) {
        var fact = reader.read(topic, key, raw);
        var outcome = projections.apply(fact, raw);
        log.debug(
                "Fact projected topic={} aggregate={} version={} outcome={}",
                topic,
                fact.aggregateId(),
                fact.sequence(),
                outcome);
    }
}
