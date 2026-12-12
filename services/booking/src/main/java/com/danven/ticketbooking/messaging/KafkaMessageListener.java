package com.danven.ticketbooking.messaging;

import com.danven.messaging.MessageDeliveryService;
import com.danven.messaging.QuarantineReplayHandler;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Invokes the receipt/effect/outbox transaction; returning permits Spring to commit the source offset. A quarantined
 * record from these topics is replayed through the same path.
 */
@Component
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
public class KafkaMessageListener implements QuarantineReplayHandler {
    private static final Logger log = LoggerFactory.getLogger(KafkaMessageListener.class);
    private final MessagingService messages;
    private final List<MessageHandler> handlers;
    private final Set<String> topics;
    private final MessageDeliveryService delivery;

    /**
     * @param messages service-owned transactions
     * @param handlers service-owned domain workflows
     * @param topics comma-separated topics this listener consumes
     * @param delivery shared process, park or quarantine decision
     */
    public KafkaMessageListener(
            MessagingService messages,
            List<MessageHandler> handlers,
            @Value("${messaging.input-topic}") String topics,
            MessageDeliveryService delivery) {
        this.messages = messages;
        this.delivery = delivery;
        this.handlers = handlers;
        this.topics = Arrays.stream(topics.split(",")).map(String::trim).collect(Collectors.toUnmodifiableSet());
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
        delivery.deliver(record, () -> process(record.topic(), record.key(), record.value()));
    }

    @Override
    public boolean supports(String topic) {
        return topics.contains(topic);
    }

    @Override
    public void replay(String topic, String key, byte[] raw) {
        process(topic, key, raw);
    }

    private void process(String topic, String key, byte[] raw) {
        messages.receive(
                raw,
                key,
                "inventory",
                topic,
                message -> {
                    var selected = handlers.stream().filter(h -> h.supports(message)).toList();
                    if (selected.size() != 1) {
                        throw new MessageContracts.Invalid("Unsupported message handler");
                    }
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
                        selected.getFirst().apply(message);
                        log.info(
                                "Kafka effect staged type={} messageId={} operationId={} correlationId={}",
                                message.type(),
                                message.messageId(),
                                message.operationId(),
                                message.correlationId());
                    }
                });
    }
}
