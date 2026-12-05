package com.danven.messaging;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.List;

/**
 * Outbox, receipt, parking and maintenance storage over the service's own {@code messaging} schema, and the listeners'
 * delivery decision. Active even with {@code messaging.enabled=false}, so business transactions keep staging messages
 * while Kafka transport is off.
 */
@AutoConfiguration
public class MessagingStoreAutoConfiguration {
    /**
     * @param db service datasource access
     * @param env {@code messaging.deferred-streams}: comma-separated stream types claimed after all others
     * @return shared messaging SQL
     */
    @Bean
    public MessagingRepository messagingRepository(JdbcTemplate db, Environment env) {
        return new MessagingRepository(
                db, List.of(env.getProperty("messaging.deferred-streams", String[].class, new String[0])));
    }

    /**
     * @param db service datasource access
     * @return retention and repair SQL
     */
    @Bean
    public MessagingMaintenanceRepository messagingMaintenanceRepository(JdbcTemplate db) {
        return new MessagingMaintenanceRepository(db);
    }

    /**
     * @param db service datasource access
     * @return parking SQL
     */
    @Bean
    public ParkedMessageRepository parkedMessageRepository(JdbcTemplate db) {
        return new ParkedMessageRepository(db);
    }

    /**
     * @param env {@code messaging.crash-point}, {@code messaging.crash-point-topic}, {@code messaging.crash-point-marker}
     * @return the crash point armed for this process; {@code none} unless a system test configured one
     */
    @Bean
    public CrashPoints.Armed messagingCrashPoints(Environment env) {
        return CrashPoints.configure(
                env.getProperty("messaging.crash-point"),
                env.getProperty("messaging.crash-point-topic"),
                env.getProperty("messaging.crash-point-marker"),
                Runtime.getRuntime()::halt);
    }

    /**
     * @param db service datasource access
     * @return consumed-partition start records
     */
    @Bean
    public ConsumerStartRepository consumerStartRepository(JdbcTemplate db) {
        return new ConsumerStartRepository(db);
    }

    /**
     * @param repository shared messaging SQL
     * @param tx service transaction template
     * @return outbox staging and relay store
     */
    @Bean
    public OutboxService outboxService(MessagingRepository repository, TransactionTemplate tx) {
        return new OutboxService(repository, tx);
    }

    /**
     * @param repository shared messaging SQL
     * @param tx service transaction template
     * @param json service serializer
     * @return receipt, ordering and quarantine handling
     */
    @Bean
    public MessageReceiptService messageReceiptService(
            MessagingRepository repository, TransactionTemplate tx, ObjectMapper json) {
        return new MessageReceiptService(repository, tx, json);
    }

    /**
     * @param parked parking SQL
     * @param streams stream locks
     * @param receipts quarantine storage
     * @param tx service transaction template
     * @param handlers the service's listeners, each applying the topics it consumes
     * @param env {@code messaging.parking.gap-grace}
     * @return per-stream parking; {@code messaging.parking.gap-grace} (default {@code PT30S}) is how long a gap may hold
     *     its partition before the waiting record parks
     */
    @Bean
    public StreamParkingService streamParkingService(
            ParkedMessageRepository parked,
            MessagingRepository streams,
            MessageReceiptService receipts,
            TransactionTemplate tx,
            ObjectProvider<QuarantineReplayHandler> handlers,
            Environment env) {
        return new StreamParkingService(
                parked,
                streams,
                receipts,
                tx,
                () -> handlers.orderedStream().toList(),
                Duration.parse(env.getProperty("messaging.parking.gap-grace", "PT30S")),
                System::nanoTime);
    }

    /**
     * @param receipts quarantine storage
     * @param parking per-stream parking
     * @param env {@code messaging.reject-key}, a system-test consumer defect; unset in every deployment
     * @return the listeners' process, park or quarantine decision
     */
    @Bean
    public MessageDeliveryService messageDeliveryService(
            MessageReceiptService receipts, StreamParkingService parking, Environment env) {
        return new MessageDeliveryService(receipts, parking, env.getProperty("messaging.reject-key"));
    }
}
