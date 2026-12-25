package com.danven.reporting.messaging;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.config.MessagingAutoConfiguration;
import com.danven.messaging.consumer.ConsumerPositionGuard;

import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

/** The Admin client reuses the library-built consumer credentials and drops consumer-only settings. */
class ReportingKafkaConfigurationTest {
    /** Only installed on the factory; these tests never assign partitions, so it needs no start records. */
    static final ConsumerPositionGuard NO_GUARD = new ConsumerPositionGuard(null);

    static MockEnvironment env(String protocol) {
        return new MockEnvironment()
                .withProperty("messaging.bootstrap", "kafka:9092")
                .withProperty("messaging.security-protocol", protocol)
                .withProperty("messaging.username", "reporting")
                .withProperty("messaging.password", "test-reporting-password")
                .withProperty("messaging.group", "reporting-projections-v1");
    }

    @Test
    void saslCredentialsComeFromTheLibraryConsumerFactory() {
        var admin = ReportingKafkaConfiguration.adminProperties(
                new MessagingAutoConfiguration(env("SASL_PLAINTEXT")).workflowConsumerFactory(NO_GUARD));

        assertThat(admin)
                .containsEntry("bootstrap.servers", "kafka:9092")
                .containsEntry("security.protocol", "SASL_PLAINTEXT")
                .containsEntry("sasl.mechanism", "PLAIN")
                .containsEntry("request.timeout.ms", 3000)
                .containsEntry("default.api.timeout.ms", 5000);
        assertThat((String) admin.get("sasl.jaas.config")).contains("username=\"reporting\"");
        assertThat(admin)
                .doesNotContainKeys(
                        "group.id",
                        "key.deserializer",
                        "value.deserializer",
                        "enable.auto.commit",
                        "auto.offset.reset",
                        "max.poll.records",
                        "allow.auto.create.topics");
    }

    @Test
    void plaintextTestBrokersNeedNoCredentials() {
        var admin = ReportingKafkaConfiguration.adminProperties(
                new MessagingAutoConfiguration(env("PLAINTEXT")).workflowConsumerFactory(NO_GUARD));
        assertThat(admin).containsEntry("security.protocol", "PLAINTEXT").doesNotContainKey("sasl.jaas.config");
    }
}
