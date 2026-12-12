package com.danven.ticketbooking.messaging;

import com.danven.messaging.MessageDeliveryService;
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
    private final MessageDeliveryService delivery;

    /**
     * @param messages service-owned transactions
     * @param handler Booking financial workflow
     * @param delivery shared process, park or quarantine decision
     */
    public KafkaPaymentResultListener(
            MessagingService messages, PaymentResultHandler handler, MessageDeliveryService delivery) {
        this.messages = messages;
        this.delivery = delivery;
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
        delivery.deliver(record, () -> process(record.topic(), record.key(), record.value()));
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
                    delivery.identify(
                            message.type(),
                            message.aggregateType(),
                            message.aggregateId(),
                            message.messageId(),
                            message.operationId(),
                            message.correlationId(),
                            message.causationId());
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
