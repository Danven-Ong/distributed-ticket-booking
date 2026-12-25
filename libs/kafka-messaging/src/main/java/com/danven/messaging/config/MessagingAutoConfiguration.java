package com.danven.messaging.config;

import com.danven.messaging.LostSequenceService;
import com.danven.messaging.MessagingCleanupService;
import com.danven.messaging.MessagingCleanupWorker;
import com.danven.messaging.MessagingDiagnosticsWorker;
import com.danven.messaging.MessagingMaintenanceRepository;
import com.danven.messaging.MessagingRepository;
import com.danven.messaging.OutboxRelayWorker;
import com.danven.messaging.OutboxService;
import com.danven.messaging.OutboxStore;
import com.danven.messaging.ParkedMessageRepository;
import com.danven.messaging.ParkedMessageWorker;
import com.danven.messaging.QuarantineReplayHandler;
import com.danven.messaging.QuarantineReplayService;
import com.danven.messaging.QuarantineReplayWorker;
import com.danven.messaging.StreamParkingService;
import com.danven.messaging.consumer.ConsumerPositionGuard;
import com.danven.messaging.consumer.ConsumerStartRepository;
import com.danven.messaging.consumer.KafkaRetryErrorHandler;
import com.danven.messaging.consumer.MessagingListenerHealthIndicator;
import com.danven.messaging.telemetry.MessageTracing;
import com.zaxxer.hikari.HikariDataSource;

import org.apache.kafka.common.serialization.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.*;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.*;

import javax.sql.DataSource;

/**
 * Shared byte transport for every service that sets {@code messaging.enabled=true}. Database transactions, not Kafka
 * transactions, protect business effects. Each service supplies its own {@link OutboxStore}, listeners, credentials,
 * group and topics through {@code messaging.*} properties. Ordered before Spring Boot's scheduling and Kafka
 * auto-configuration so these beans are the ones used.
 */
@AutoConfiguration(
        beforeName = {
            "org.springframework.boot.autoconfigure.task.TaskSchedulingAutoConfiguration",
            "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration"
        })
@EnableKafka
@EnableScheduling
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
public class MessagingAutoConfiguration {
    private final Environment env;

    /**
     * @param env service-local connection and scheduling settings
     */
    public MessagingAutoConfiguration(Environment env) {
        this.env = env;
    }

    private Map<String, Object> common() {
        var common = new HashMap<String, Object>();
        common.put("bootstrap.servers", env.getRequiredProperty("messaging.bootstrap"));
        String protocol = env.getProperty("messaging.security-protocol", "SASL_PLAINTEXT");
        common.put("security.protocol", protocol);
        if (protocol.startsWith("SASL")) {
            String user = env.getRequiredProperty("messaging.username"),
                    password = env.getRequiredProperty("messaging.password");
            if (!user.matches("[A-Za-z0-9_-]+") || !password.matches("[A-Za-z0-9._:-]{16,128}")) {
                throw new IllegalArgumentException("Kafka credential must be 16-128 safe ASCII characters");
            }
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
        return common;
    }

    /**
     * @return managed producer factory retaining the existing delivery bounds and exact-byte serializer
     */
    @Bean
    public ProducerFactory<String, byte[]> workflowProducerFactory() {
        var common = common();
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
        return new DefaultKafkaProducerFactory<>(p);
    }

    /**
     * @param factory service-owned producer lifecycle
     * @return publisher with no JSON conversion
     */
    @Bean
    public KafkaTemplate<String, byte[]> workflowKafkaTemplate(ProducerFactory<String, byte[]> factory) {
        return new KafkaTemplate<>(factory);
    }

    /**
     * @return consumer factory retaining stored group offsets; auto commits and auto topic creation stay disabled, and
     *     the client never chooses a start position by itself ({@code auto.offset.reset=none}): a missing or deleted
     *     position is decided by {@link ConsumerPositionGuard}
     * @param guard start-position decisions, installed ahead of Spring's assignment handling
     */
    @Bean
    public ConsumerFactory<String, byte[]> workflowConsumerFactory(ConsumerPositionGuard guard) {
        var common = common();
        var c = new HashMap<>(common);
        c.put("key.deserializer", StringDeserializer.class);
        c.put("value.deserializer", ByteArrayDeserializer.class);
        c.put("group.id", env.getRequiredProperty("messaging.group"));
        c.put("enable.auto.commit", false);
        c.put("default.api.timeout.ms", 3000);
        c.put("request.timeout.ms", 3000);
        c.put("auto.offset.reset", "none");
        c.put("max.poll.records", 1);
        c.put("session.timeout.ms", env.getProperty("messaging.session-timeout-ms", Integer.class, 45000));
        c.put("heartbeat.interval.ms", env.getProperty("messaging.heartbeat-interval-ms", Integer.class, 3000));
        c.put("allow.auto.create.topics", false);
        var factory = new DefaultKafkaConsumerFactory<String, byte[]>(c);
        guard.install(factory);
        return factory;
    }

    /**
     * @return ordinary business scheduler, preserving its existing configured pool size
     */
    @Bean
    public ThreadPoolTaskScheduler taskScheduler() {
        var timer = new ThreadPoolTaskScheduler();
        timer.setPoolSize(env.getProperty("spring.task.scheduling.pool.size", Integer.class, 2));
        timer.setThreadNamePrefix("business-worker-");
        return timer;
    }

    /**
     * @return isolated relay scheduler; provider calls cannot occupy its thread
     */
    @Bean
    public ThreadPoolTaskScheduler outboxRelayScheduler() {
        var timer = new ThreadPoolTaskScheduler();
        timer.setPoolSize(1);
        timer.setThreadNamePrefix("outbox-relay-");
        timer.setWaitForTasksToCompleteOnShutdown(true);
        timer.setAwaitTerminationSeconds(15);
        return timer;
    }

    /**
     * @return isolated timer for failed-partition resumption, never shared with provider recovery or relay sends
     */
    @Bean
    public ThreadPoolTaskScheduler kafkaRetryScheduler() {
        var timer = new ThreadPoolTaskScheduler();
        timer.setPoolSize(1);
        timer.setThreadNamePrefix("kafka-retry-");
        timer.setRemoveOnCancelPolicy(true);
        return timer;
    }

    /**
     * @param starts the service database's start records
     * @return start-position decisions for every listener container of this service
     */
    @Bean
    public ConsumerPositionGuard consumerPositionGuard(ConsumerStartRepository starts) {
        return new ConsumerPositionGuard(starts);
    }

    /**
     * @param timer independent retry timer
     * @param guard receives positions the Kafka client refuses at runtime
     * @return partition-scoped retry policy; infrastructure errors never become skipped records
     */
    @Bean
    public KafkaRetryErrorHandler workflowErrorHandler(
            @Qualifier("kafkaRetryScheduler") ThreadPoolTaskScheduler timer, ConsumerPositionGuard guard) {
        return new KafkaRetryErrorHandler(new ListenerContainerPauseService(null, timer), guard);
    }

    /**
     * @param consumers service-owned consumer factory
     * @param errors failed-partition retry handling
     * @return one record listener thread per instance; offsets commit only after the listener's DB commit
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, byte[]> kafkaListenerContainerFactory(
            ConsumerFactory<String, byte[]> consumers, KafkaRetryErrorHandler errors) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, byte[]>();
        factory.setConsumerFactory(consumers);
        factory.setConcurrency(1);
        factory.setCommonErrorHandler(errors);
        var settings = factory.getContainerProperties();
        settings.setAckMode(ContainerProperties.AckMode.RECORD);
        // The guard (installed on the consumer factory) positions new partitions and commits them itself.
        settings.setAssignmentCommitOption(ContainerProperties.AssignmentCommitOption.NEVER);
        settings.setSyncCommits(true);
        settings.setSyncCommitTimeout(Duration.ofSeconds(3));
        // A service may start before the separate topic/ACL setup job has completed, or lose permissions briefly.
        settings.setAuthExceptionRetryInterval(Duration.ofSeconds(2));
        settings.setPollTimeout(100);
        settings.setShutdownTimeout(15000);
        return factory;
    }

    /**
     * @param outbox service-owned outbox
     * @param relayDataSource the relay's own connections, when {@code messaging.relay-connections} is set
     * @param publisher byte publisher
     * @return relay on the isolated relay scheduler; it depends on that scheduler so that it is stopped first, because
     *     during a backlog the scheduler would otherwise wait for a run that never ends
     */
    @Bean
    @DependsOn("outboxRelayScheduler")
    public OutboxRelayWorker outboxRelayWorker(
            OutboxStore outbox,
            @Qualifier("outboxRelayDataSource") ObjectProvider<DataSource> relayDataSource,
            KafkaTemplate<String, byte[]> publisher,
            MessageTracing tracing) {
        var own = relayDataSource.getIfAvailable();
        return new OutboxRelayWorker(
                own == null ? outbox : store(own, tracing),
                publisher,
                env.getProperty("messaging.relay-max-records", Integer.class, 16),
                Duration.parse(env.getProperty("messaging.relay-budget", "PT0.25S")),
                tracing);
    }

    private OutboxStore store(DataSource source, MessageTracing tracing) {
        return new OutboxService(
                new MessagingRepository(
                        new JdbcTemplate(source), MessagingStoreAutoConfiguration.deferredStreams(env), tracing),
                new TransactionTemplate(new DataSourceTransactionManager(source)));
    }

    /**
     * @return isolated timer for retention and repair work, so slow cleanup never delays business work or relay sends
     */
    @Bean
    public ThreadPoolTaskScheduler messagingMaintenanceScheduler() {
        var timer = new ThreadPoolTaskScheduler();
        timer.setPoolSize(1);
        timer.setThreadNamePrefix("messaging-maintenance-");
        timer.setWaitForTasksToCompleteOnShutdown(true);
        timer.setAwaitTerminationSeconds(15);
        return timer;
    }

    /**
     * @param repository retention SQL over the service's own schema
     * @param parked parking SQL; resolved parked rows follow the resolved-quarantine window
     * @param tx service transaction template
     * @return validated cleanup; receipts and resolved quarantine rows are pruned unless
     *     {@code messaging.cleanup.receipts=false} or {@code messaging.cleanup.resolved-quarantine=false}
     */
    @Bean
    @ConditionalOnProperty(name = "messaging.cleanup.enabled", havingValue = "true", matchIfMissing = true)
    public MessagingCleanupService messagingCleanupService(
            MessagingMaintenanceRepository repository, ParkedMessageRepository parked, TransactionTemplate tx) {
        return new MessagingCleanupService(
                repository,
                parked,
                tx,
                new MessagingCleanupService.Settings(
                        Duration.parse(env.getProperty("messaging.cleanup.outbox-retention", "P21D")),
                        Duration.parse(env.getProperty("messaging.cleanup.receipt-retention", "P15D")),
                        env.getProperty("messaging.cleanup.receipts", Boolean.class, true),
                        Duration.parse(env.getProperty("messaging.cleanup.resolved-quarantine-retention", "P30D")),
                        env.getProperty("messaging.cleanup.resolved-quarantine", Boolean.class, true),
                        env.getProperty("messaging.cleanup.batch-size", Integer.class, 500),
                        Duration.parse(env.getProperty("messaging.cleanup.budget", "PT2S"))));
    }

    /**
     * @param cleanup validated retention batches
     * @return scheduled cleanup on the maintenance scheduler
     */
    @Bean
    @ConditionalOnProperty(name = "messaging.cleanup.enabled", havingValue = "true", matchIfMissing = true)
    public MessagingCleanupWorker messagingCleanupWorker(MessagingCleanupService cleanup, MessageTracing tracing) {
        return new MessagingCleanupWorker(cleanup, tracing);
    }

    /**
     * @param repository quarantine claim and resolution SQL
     * @param tx service transaction template
     * @param handlers the service's listeners, each replaying the topics it consumes
     * @return replay of operator-requested quarantine rows
     */
    @Bean
    public QuarantineReplayService quarantineReplayService(
            MessagingMaintenanceRepository repository,
            TransactionTemplate tx,
            ObjectProvider<QuarantineReplayHandler> handlers,
            MessageTracing tracing) {
        return new QuarantineReplayService(repository, tx, handlers.orderedStream().toList(), tracing);
    }

    /**
     * @param replays claim, dispatch and resolution
     * @return replay polling on the maintenance scheduler
     */
    @Bean
    public QuarantineReplayWorker quarantineReplayWorker(QuarantineReplayService replays, MessageTracing tracing) {
        return new QuarantineReplayWorker(replays, tracing);
    }

    /**
     * @param parking parking decisions and drain
     * @param lostSequences operator acknowledgements of lost sequences
     * @return acknowledgement decisions and parked-message drain on the maintenance scheduler
     */
    @Bean
    public ParkedMessageWorker parkedMessageWorker(
            StreamParkingService parking, LostSequenceService lostSequences, MessageTracing tracing) {
        return new ParkedMessageWorker(parking, lostSequences, tracing);
    }

    /**
     * @param outbox service-owned outbox
     * @param parking parked-stream counts
     * @param lostSequences acknowledged-loss counts
     * @return periodic backlog, quarantine, parking and acknowledged-loss logging
     */
    @Bean
    public MessagingDiagnosticsWorker messagingDiagnosticsWorker(
            OutboxStore outbox,
            StreamParkingService parking,
            LostSequenceService lostSequences,
            MessageTracing tracing) {
        return new MessagingDiagnosticsWorker(outbox, parking, lostSequences, tracing);
    }

    /**
     * Connections reserved for the relay. Without them it queues for the service's pool behind every web request, and a
     * crowd of waiting customers then delays the messages that would finish their orders.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = {"com.zaxxer.hikari.HikariDataSource", "org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails"})
    @ConditionalOnProperty(name = "messaging.relay-connections")
    static class RelayConnectionConfiguration {
        /**
         * @param database the service's own database and credentials
         * @param env {@code messaging.relay-connections}: size of the relay's pool
         * @return pool injected only by name, so the service's own datasource stays the default one
         */
        @Bean(defaultCandidate = false)
        HikariDataSource outboxRelayDataSource(JdbcConnectionDetails database, Environment env) {
            var pool = new HikariDataSource();
            pool.setPoolName("outbox-relay");
            pool.setJdbcUrl(database.getJdbcUrl());
            pool.setUsername(database.getUsername());
            pool.setPassword(database.getPassword());
            pool.setMaximumPoolSize(env.getRequiredProperty("messaging.relay-connections", Integer.class));
            pool.setConnectionTimeout(5000);
            return pool;
        }
    }

    /** Registered only when the service has Spring Boot health support (Actuator). */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.springframework.boot.health.contributor.HealthIndicator")
    static class ListenerHealthConfiguration {
        /**
         * @param guard partition refusals
         * @param registry the service's listener containers
         * @return {@code messagingListener} health: DOWN while a partition is refused or a listener has stopped
         */
        @Bean
        MessagingListenerHealthIndicator messagingListenerHealthIndicator(
                ConsumerPositionGuard guard, KafkaListenerEndpointRegistry registry) {
            return new MessagingListenerHealthIndicator(guard, registry);
        }
    }
}
