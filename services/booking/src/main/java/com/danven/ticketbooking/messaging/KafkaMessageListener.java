package com.danven.ticketbooking.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

/** Invokes the receipt/effect/outbox transaction; returning permits Spring to commit the source offset. */
@Component
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
public class KafkaMessageListener {
    private static final Logger log = LoggerFactory.getLogger(KafkaMessageListener.class);
    private final MessagingService messages;
    private final List<MessageHandler> handlers;

    /**
     * @param messages service-owned transactions
     * @param handlers service-owned domain workflows
     */
    public KafkaMessageListener(MessagingService messages, List<MessageHandler> handlers) {
        this.messages = messages;
        this.handlers = handlers;
    }

    /**
     * @param record original key/bytes and source coordinates
     * @throws RuntimeException failed DB work, including failed quarantine, must reach the container for retry
     */
    @KafkaListener(
            id = "workflow-listener",
            groupId = "${messaging.group}",
            topics = "#{'${messaging.input-topic}'.split(',')}")
    public void receive(ConsumerRecord<String, byte[]> record) {
        try {
            messages.receive(
                    record.value(),
                    record.key(),
                    "inventory",
                    record.topic(),
                    message -> {
                        var selected = handlers.stream().filter(h -> h.supports(message)).toList();
                        if (selected.size() != 1) {
                            throw new MessageContracts.Invalid("Unsupported message handler");
                        }
                        try (var operation = MDC.putCloseable("operationId", message.operationId().toString());
                                var correlation =
                                        MDC.putCloseable("correlationId", message.correlationId().toString())) {
                            selected.getFirst().apply(message);
                            log.info(
                                    "Kafka effect staged type={} messageId={} operationId={} correlationId={}",
                                    message.type(),
                                    message.messageId(),
                                    message.operationId(),
                                    message.correlationId());
                        }
                    });
        } catch (com.danven.messaging.InvalidMessageException invalid) {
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
