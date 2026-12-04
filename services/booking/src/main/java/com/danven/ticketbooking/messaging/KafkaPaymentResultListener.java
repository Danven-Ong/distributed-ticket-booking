package com.danven.ticketbooking.messaging;

import com.danven.messaging.QuarantineReplayHandler;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes {@code payment.results.v1} in its own consumer group, so Payment results never share offsets or a retry
 * pause with Inventory topics. Returning permits Spring to commit the offset after the database commit. A quarantined
 * result is replayed through the same path.
 */
@Component
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
public class KafkaPaymentResultListener implements QuarantineReplayHandler {
    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentResultListener.class);
    private final MessagingService messages;
    private final PaymentResultHandler handler;

    /**
     * @param messages service-owned transactions
     * @param handler Booking financial workflow
     */
    public KafkaPaymentResultListener(MessagingService messages, PaymentResultHandler handler) {
        this.messages = messages;
        this.handler = handler;
    }

    /**
     * @param record original key/bytes and source coordinates
     * @throws RuntimeException failed DB work, including failed quarantine, must reach the container for retry
     */
    @KafkaListener(
            id = "payment-result-listener",
            groupId = "${messaging.payment-group:booking-payments-v1}",
            topics = PaymentMessageContracts.RESULT_TOPIC)
    public void receive(ConsumerRecord<String, byte[]> record) {
        try {
            process(record.topic(), record.key(), record.value());
        } catch (com.danven.messaging.InvalidMessageException invalid) {
            messages.quarantine(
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
        return PaymentMessageContracts.RESULT_TOPIC.equals(topic);
    }

    @Override
    public void replay(String topic, String key, byte[] raw) {
        process(topic, key, raw);
    }

    private void process(String topic, String key, byte[] raw) {
        messages.receivePayment(
                raw,
                key,
                topic,
                message -> {
                    try (var operation = MDC.putCloseable("operationId", message.operationId().toString());
                            var correlation = MDC.putCloseable("correlationId", message.correlationId().toString())) {
                        handler.apply(message);
                        log.info(
                                "Payment result applied type={} messageId={} operationId={} checkout={}",
                                message.type(),
                                message.messageId(),
                                message.operationId(),
                                message.aggregateId());
                    }
                });
    }
}
