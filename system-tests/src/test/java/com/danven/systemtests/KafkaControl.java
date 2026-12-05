package com.danven.systemtests;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Broker faults and observations: pause the container, delete records, read offsets, lag and raw records. */
final class KafkaControl {
    private final KafkaContainer kafka;

    KafkaControl(KafkaContainer kafka) {
        this.kafka = kafka;
    }

    Admin admin() {
        return Admin.create(
                Map.of(
                        "bootstrap.servers",
                        kafka.getBootstrapServers(),
                        "request.timeout.ms",
                        "5000",
                        "default.api.timeout.ms",
                        "10000"));
    }

    /** {@code docker pause}: the broker process is frozen; connections stay open and every request times out. */
    void pause() {
        DockerClientFactory.instance().client().pauseContainerCmd(kafka.getContainerId()).exec();
    }

    void unpause() {
        DockerClientFactory.instance().client().unpauseContainerCmd(kafka.getContainerId()).exec();
    }

    /** Waits until a stopped service's group has no members left (its session timed out). */
    void awaitNoMembers(String group) throws Exception {
        Waits.until(
                Duration.ofSeconds(45),
                "group " + group + " without members",
                () -> {
                    try (var admin = admin()) {
                        return admin.describeConsumerGroups(List.of(group))
                                .all()
                                .get(10, TimeUnit.SECONDS)
                                .get(group)
                                .members()
                                .isEmpty();
                    }
                });
    }

    /** @return committed offset per partition of one topic for a group; partitions without one are absent */
    Map<Integer, Long> committed(String group, String topic) throws Exception {
        try (var admin = admin()) {
            var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            var result = new HashMap<Integer, Long>();
            offsets.forEach(
                    (partition, offset) -> {
                        if (partition.topic().equals(topic) && offset != null) {
                            result.put(partition.partition(), offset.offset());
                        }
                    });
            return result;
        }
    }

    /** @return records published but not committed by the group, summed over the given topics */
    long lag(String group, List<String> topics) throws Exception {
        try (var admin = admin()) {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            var request = new HashMap<TopicPartition, OffsetSpec>();
            for (String topic : topics) {
                for (int p = 0; p < 3; p++) {
                    request.put(new TopicPartition(topic, p), OffsetSpec.latest());
                }
            }
            long lag = 0;
            for (var end : admin.listOffsets(request).all().get(10, TimeUnit.SECONDS).entrySet()) {
                OffsetAndMetadata at = committed.get(end.getKey());
                lag += end.getValue().offset() - (at == null ? 0 : at.offset());
            }
            return lag;
        }
    }

    long logStart(String topic, int partition) throws Exception {
        try (var admin = admin()) {
            var tp = new TopicPartition(topic, partition);
            return admin.listOffsets(Map.of(tp, OffsetSpec.earliest())).all().get(10, TimeUnit.SECONDS).get(tp).offset();
        }
    }

    long logEnd(String topic, int partition) throws Exception {
        try (var admin = admin()) {
            var tp = new TopicPartition(topic, partition);
            return admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get(10, TimeUnit.SECONDS).get(tp).offset();
        }
    }

    void deleteBefore(String topic, int partition, long offset) throws Exception {
        try (var admin = admin()) {
            admin.deleteRecords(Map.of(new TopicPartition(topic, partition), RecordsToDelete.beforeOffset(offset)))
                    .all()
                    .get(15, TimeUnit.SECONDS);
        }
    }

    /** @return the value of one retained record, as text */
    String value(String topic, int partition, long offset) {
        var config = new HashMap<String, Object>();
        config.put("bootstrap.servers", kafka.getBootstrapServers());
        config.put("enable.auto.commit", false);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
            var tp = new TopicPartition(topic, partition);
            consumer.assign(List.of(tp));
            consumer.seek(tp, offset);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.offset() == offset) {
                        return new String(record.value(), StandardCharsets.UTF_8);
                    }
                }
            }
            throw new IllegalStateException("No record at " + tp + "@" + offset);
        }
    }

    /** Where a record sits. */
    record Position(int partition, long offset) {}

    /** @return how many retained records of the topic contain the text (for example a message ID) */
    int recordsContaining(String topic, String text) {
        return locate(topic, text).size();
    }

    /** @return positions of every retained record of the topic whose value contains the text */
    List<Position> locate(String topic, String text) {
        var config = new HashMap<String, Object>();
        config.put("bootstrap.servers", kafka.getBootstrapServers());
        config.put("enable.auto.commit", false);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
            var partitions = List.of(0, 1, 2).stream().map(p -> new TopicPartition(topic, p)).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var ends = consumer.endOffsets(partitions);
            var found = new java.util.ArrayList<Position>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (System.nanoTime() < deadline
                    && partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p))) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (new String(record.value(), StandardCharsets.UTF_8).contains(text)) {
                        found.add(new Position(record.partition(), record.offset()));
                    }
                }
            }
            return found;
        }
    }
}
