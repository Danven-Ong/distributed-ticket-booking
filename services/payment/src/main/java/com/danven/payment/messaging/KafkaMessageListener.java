package com.danven.payment.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Invokes the receipt/effect/outbox transaction; returning permits Spring to commit the source offset. */
@Component
@ConditionalOnProperty(name = "payment.messaging.enabled", havingValue = "true")
public class KafkaMessageListener {
    private static final Logger log = LoggerFactory.getLogger(KafkaMessageListener.class);
    private final MessagingService messages;
    private final MessageHandler handler;

    /**
     * @param messages service-owned transactions
     * @param handler Payment command adapter
     */
    public KafkaMessageListener(MessagingService messages, MessageHandler handler) {
        this.messages = messages;
        this.handler = handler;
    }

    /**
     * @param record original key/bytes and source coordinates
     * @throws RuntimeException failed DB work, including failed quarantine, must reach the container for retry
     */
    @KafkaListener(
            id = "payment-command-listener",
            groupId = "${payment.messaging.group}",
            topics = "${payment.messaging.input-topic}")
    public void receive(ConsumerRecord<String, byte[]> record) {
        try {
            messages.receive(
                    record.value(),
                    record.key(),
                    "booking",
                    record.topic(),
                    message -> {
                        try (var operation = MDC.putCloseable("operationId", message.operationId().toString());
                                var correlation =
                                        MDC.putCloseable("correlationId", message.correlationId().toString())) {
                            handler.apply(message);
                            log.info(
                                    "Kafka effect staged type={} messageId={} operationId={} correlationId={}",
                                    message.type(),
                                    message.messageId(),
                                    message.operationId(),
                                    message.correlationId());
                        }
                    });
        } catch (PaymentMessageContracts.Invalid invalid) {
            messages.quarantine(
                    record.topic(), record.partition(), record.offset(), record.value(), invalid.getMessage());
            log.warn(
                    "Kafka record quarantined topic={} partition={} offset={} reason={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    invalid.getMessage());
        }
    }
}
