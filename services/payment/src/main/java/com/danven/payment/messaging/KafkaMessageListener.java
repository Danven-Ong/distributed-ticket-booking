package com.danven.payment.messaging;

import com.danven.messaging.QuarantineReplayHandler;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Invokes the receipt/effect/outbox transaction; returning permits Spring to commit the source offset. A quarantined
 * command is replayed through the same path and converges by operation ID like any re-sent command.
 */
@Component
public class KafkaMessageListener implements QuarantineReplayHandler {
    private static final Logger log = LoggerFactory.getLogger(KafkaMessageListener.class);
    private final MessagingService messages;
    private final MessageHandler handler;
    private final String topic;

    /**
     * @param messages service-owned transactions
     * @param handler Payment command adapter
     * @param topic the command topic this listener consumes
     */
    public KafkaMessageListener(
            MessagingService messages, MessageHandler handler, @Value("${messaging.input-topic}") String topic) {
        this.messages = messages;
        this.handler = handler;
        this.topic = topic.trim();
    }

    /**
     * @param record original key/bytes and source coordinates
     * @throws RuntimeException failed DB work, including failed quarantine, must reach the container for retry
     */
    @KafkaListener(
            id = "payment-command-listener",
            groupId = "${messaging.group}",
            topics = "${messaging.input-topic}")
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
        return this.topic.equals(topic);
    }

    @Override
    public void replay(String topic, String key, byte[] raw) {
        process(topic, key, raw);
    }

    private void process(String topic, String key, byte[] raw) {
        messages.receive(
                raw,
                key,
                "booking",
                topic,
                message -> {
                    try (var operation = MDC.putCloseable("operationId", message.operationId().toString());
                            var correlation = MDC.putCloseable("correlationId", message.correlationId().toString())) {
                        handler.apply(message);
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
