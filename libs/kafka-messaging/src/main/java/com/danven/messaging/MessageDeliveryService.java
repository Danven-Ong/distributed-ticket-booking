package com.danven.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What a listener does with one Kafka record: process it, park it behind a missing predecessor, or quarantine it.
 * Returning normally lets Spring commit the source offset, so it does so only after the effect, the parked copy or the
 * quarantine copy is durable. Anything else (a database outage, a gap still inside its grace period) propagates to the
 * container, which retries the record at its offset.
 */
public class MessageDeliveryService {
    private static final Logger log = LoggerFactory.getLogger(MessageDeliveryService.class);
    private final MessageReceiptService receipts;
    private final StreamParkingService parking;

    /**
     * @param receipts quarantine storage
     * @param parking per-stream parking
     */
    public MessageDeliveryService(MessageReceiptService receipts, StreamParkingService parking) {
        this.receipts = receipts;
        this.parking = parking;
    }

    /**
     * @param record original key, bytes and source coordinates
     * @param process the service's validation, receipt and effect path for this record
     * @throws RuntimeException unfinished work that must be retried without advancing the offset
     */
    public void deliver(ConsumerRecord<String, byte[]> record, Runnable process) {
        try {
            try {
                process.run();
            } catch (SequenceGapException gap) {
                if (!parking.park(
                        gap.gap(), record.topic(), record.partition(), record.offset(), record.key(), record.value())) {
                    throw gap;
                }
            }
        } catch (InvalidMessageException invalid) {
            receipts.quarantine(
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
}
