package com.danven.messaging.config;

import com.danven.messaging.CrashPoints;
import com.danven.messaging.LostSequenceRepository;
import com.danven.messaging.LostSequenceService;
import com.danven.messaging.MessageDeliveryService;
import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.MessagingMaintenanceRepository;
import com.danven.messaging.MessagingRepository;
import com.danven.messaging.OutboxService;
import com.danven.messaging.ParkedMessageRepository;
import com.danven.messaging.QuarantineReplayHandler;
import com.danven.messaging.StreamParkingService;
import com.danven.messaging.consumer.ConsumerStartRepository;
import com.danven.messaging.telemetry.MessageTracing;
import com.danven.messaging.telemetry.MicrometerMessageTracing;
import io.micrometer.tracing.Tracer;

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
    public MessagingRepository messagingRepository(JdbcTemplate db, Environment env, MessageTracing tracing) {
        return new MessagingRepository(db, deferredStreams(env), tracing);
    }

    static List<String> deferredStreams(Environment env) {
        return List.of(env.getProperty("messaging.deferred-streams", String[].class, new String[0]));
    }

    /**
     * @param tracer the service's tracer, when it has one
     * @return trace context across durable messaging; records nothing without a tracer
     */
    @Bean
    public MessageTracing messageTracing(ObjectProvider<Tracer> tracer) {
        var available = tracer.getIfAvailable();
        return available == null || available == Tracer.NOOP
                ? MessageTracing.noop()
                : new MicrometerMessageTracing(available);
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
    public ParkedMessageRepository parkedMessageRepository(JdbcTemplate db, MessageTracing tracing) {
        return new ParkedMessageRepository(db, tracing);
    }

    /**
     * @param db service datasource access
     * @return lost-sequence request SQL
     */
    @Bean
    public LostSequenceRepository lostSequenceRepository(JdbcTemplate db) {
        return new LostSequenceRepository(db);
    }

    /**
     * @param requests lost-sequence request SQL
     * @param streams stream locks
     * @param tx service transaction template
     * @param env {@code messaging.lost-sequence.min-gap-age}
     * @return operator acknowledgement of lost sequences; a loss may be acknowledged only once the stream's oldest
     *     parked message has waited {@code messaging.lost-sequence.min-gap-age} (default {@code PT15M})
     */
    @Bean
    public LostSequenceService lostSequenceService(
            LostSequenceRepository requests,
            MessagingRepository streams,
            TransactionTemplate tx,
            Environment env,
            MessageTracing tracing) {
        return new LostSequenceService(
                        requests,
                        streams,
                        tx,
                        Duration.parse(env.getProperty("messaging.lost-sequence.min-gap-age", "PT15M")))
                .withTracing(tracing);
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
            Environment env,
            MessageTracing tracing) {
        return new StreamParkingService(
                parked,
                streams,
                receipts,
                tx,
                () -> handlers.orderedStream().toList(),
                Duration.parse(env.getProperty("messaging.parking.gap-grace", "PT30S")),
                System::nanoTime)
                .withTracing(tracing);
    }

    /**
     * @param receipts quarantine storage
     * @param parking per-stream parking
     * @param env {@code messaging.reject-key}, a system-test consumer defect; unset in every deployment
     * @return the listeners' process, park or quarantine decision
     */
    @Bean
    public MessageDeliveryService messageDeliveryService(
            MessageReceiptService receipts, StreamParkingService parking, Environment env, MessageTracing tracing) {
        return new MessageDeliveryService(receipts, parking, env.getProperty("messaging.reject-key"))
                .withTracing(tracing);
    }
}
