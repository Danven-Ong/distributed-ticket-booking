package com.danven.messaging.consumer;

import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Optional;

/**
 * The service database's memory of where each consumed partition started, in {@code messaging.consumer_start}. Kafka
 * cannot tell a brand-new group from one whose saved position was deleted; this table can.
 */
public class ConsumerStartRepository {
    private final JdbcTemplate db;

    /**
     * @param db service-owned datasource access; statements keep a five-second timeout
     */
    public ConsumerStartRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * @param group consumer group
     * @param topic consumed topic
     * @param partition consumed partition
     * @return the offset this group first started from on that partition, if it ever started there
     */
    public Optional<Long> startedAt(String group, String topic, int partition) {
        return db.queryForList(
                        "SELECT initial_offset FROM messaging.consumer_start WHERE group_id=? AND topic=? AND"
                                + " partition_id=?",
                        Long.class,
                        group,
                        topic,
                        partition)
                .stream()
                .findFirst();
    }

    /**
     * Records where the group starts (or, for a partition consumed before this table existed, adopts its committed
     * offset). An existing record is kept.
     *
     * @param group consumer group
     * @param topic consumed topic
     * @param partition consumed partition
     * @param offset start offset
     * @param adopted whether the offset was an existing committed position rather than a fresh start
     */
    public void record(String group, String topic, int partition, long offset, boolean adopted) {
        db.update(
                "INSERT INTO messaging.consumer_start(group_id,topic,partition_id,initial_offset,adopted) VALUES"
                        + " (?,?,?,?,?) ON CONFLICT DO NOTHING",
                group,
                topic,
                partition,
                offset,
                adopted);
    }
}
