package com.danven.messaging;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.util.List;

/**
 * Outbox, receipt and maintenance storage over the service's own {@code messaging} schema. Active even with
 * {@code messaging.enabled=false}, so business transactions keep staging messages while Kafka transport is off.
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
}
