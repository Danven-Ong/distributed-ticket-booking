package com.danven.ticketbooking.messaging;

import jakarta.annotation.PreDestroy;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.*;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** At-least-once transport; database receipts and business identities make repeated delivery safe. */
@Component
@EnableScheduling
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
public class KafkaTransport {
    private static final Logger log = LoggerFactory.getLogger(KafkaTransport.class);
    private final MessagingService messages;
    private final MessageHandler handler;
    private final KafkaProducer<String, byte[]> producer;
    private final KafkaConsumer<String, byte[]> consumer;
    private final String expected;
    private volatile boolean stopped;
    private final Map<TopicPartition, Long> retryAt = new HashMap<>();

    public KafkaTransport(MessagingService messages, MessageHandler handler, Environment env) {
        this.messages = messages;
        this.handler = handler;
        expected = env.getRequiredProperty("messaging.expected-producer");
        var common = new HashMap<String, Object>();
        common.put("bootstrap.servers", env.getRequiredProperty("messaging.bootstrap"));
        String protocol = env.getProperty("messaging.security-protocol", "SASL_PLAINTEXT");
        common.put("security.protocol", protocol);
        if (protocol.startsWith("SASL")) {
            String user = env.getRequiredProperty("messaging.username"),
                    password = env.getRequiredProperty("messaging.password");
            if (!user.matches("[A-Za-z0-9_-]+") || !password.matches("[A-Za-z0-9._:-]{16,128}"))
                throw new IllegalArgumentException("Kafka credential must be 16-128 safe ASCII characters");
            common.put("sasl.mechanism", "PLAIN");
            common.put(
                    "sasl.jaas.config",
                    "org.apache.kafka.common.security.plain.PlainLoginModule required username="
                            + (char) 34
                            + user
                            + (char) 34
                            + " password="
                            + (char) 34
                            + password
                            + (char) 34
                            + ";");
        }
        var p = new HashMap<>(common);
        p.put("key.serializer", StringSerializer.class);
        p.put("value.serializer", ByteArraySerializer.class);
        p.put("compression.type", env.getProperty("messaging.compression-type", "none"));
        p.put("enable.idempotence", true);
        p.put("acks", "all");
        p.put("max.in.flight.requests.per.connection", 1);
        p.put("max.block.ms", 3000);
        p.put("request.timeout.ms", 3000);
        p.put("delivery.timeout.ms", 7000);
        producer = new KafkaProducer<>(p);
        var c = new HashMap<>(common);
        c.put("key.deserializer", StringDeserializer.class);
        c.put("value.deserializer", ByteArrayDeserializer.class);
        c.put("group.id", env.getRequiredProperty("messaging.group"));
        c.put("enable.auto.commit", false);
        c.put("default.api.timeout.ms", 3000);
        c.put("request.timeout.ms", 3000);
        c.put("auto.offset.reset", "earliest");
        c.put("max.poll.records", 1);
        c.put("allow.auto.create.topics", false);
        consumer = new KafkaConsumer<>(c);
        consumer.subscribe(List.of(env.getRequiredProperty("messaging.input-topic")));
    }

    /** Sends outside database locks; an expired lease can only cause a duplicate, never a new intended effect. */
    @Scheduled(fixedDelayString = "${messaging.relay-delay-ms:200}")
    public void relay() {
        if (stopped) return;
        OutboxDelivery work = null;
        try {
            work = messages.claim();
            if (work == null) return;
            producer.send(
                            new ProducerRecord<>(
                                    work.topic(),
                                    work.aggregate().toString(),
                                    work.body().getBytes(StandardCharsets.UTF_8)))
                    .get(8, TimeUnit.SECONDS);
            messages.published(work);
        } catch (Exception e) {
            if (work != null) messages.failed(work);
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            log.warn("Outbox publication deferred: {}", e.getClass().getSimpleName());
        }
    }

    /** Commits only after durable effects or quarantine; failed database work seeks back for redelivery. */
    @Scheduled(fixedDelayString = "${messaging.consumer-delay-ms:200}")
    public synchronized void consume() {
        if (stopped) return;
        try {
            var assigned = consumer.assignment();
            retryAt.entrySet()
                    .removeIf(
                            e -> {
                                if (!assigned.contains(e.getKey())) return true;
                                if (System.nanoTime() >= e.getValue()) {
                                    consumer.resume(Set.of(e.getKey()));
                                    return true;
                                }
                                return false;
                            });
            for (var record : consumer.poll(Duration.ofMillis(100))) {
                var partition = new TopicPartition(record.topic(), record.partition());
                try {
                    try {
                        messages.receive(record.value(), record.key(), expected, handler::apply);
                    } catch (MessageContracts.Invalid e) {
                        messages.quarantine(
                                record.topic(), record.partition(), record.offset(), record.value(), e.getMessage());
                    }
                    consumer.commitSync(
                            Map.of(partition, new OffsetAndMetadata(record.offset() + 1)), Duration.ofSeconds(3));
                } catch (RuntimeException e) {
                    consumer.seek(partition, record.offset());
                    consumer.pause(Set.of(partition));
                    retryAt.put(partition, System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
                    throw e;
                }
            }
        } catch (RuntimeException e) {
            log.warn("Consumer work deferred: {}", e.getClass().getSimpleName());
        }
    }

    @PreDestroy
    public synchronized void close() {
        if (stopped) return;
        stopped = true;
        consumer.close(Duration.ofSeconds(5));
        producer.close(Duration.ofSeconds(5));
    }
}
