package com.danven.reporting.messaging;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka {@link Admin} client for lag sampling, built from the shared library's consumer configuration so Reporting
 * reuses its credential validation and JAAS construction instead of copying them. The map is never logged.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
public class ReportingKafkaConfiguration {
    /**
     * @param consumers library-built consumer factory with Reporting's bootstrap servers and credentials
     * @return only the Admin-supported keys, with bounded timeouts
     */
    static Map<String, Object> adminProperties(ConsumerFactory<?, ?> consumers) {
        var admin = new HashMap<String, Object>();
        consumers.getConfigurationProperties().forEach((key, value) -> {
            if (AdminClientConfig.configNames().contains(key)) {
                admin.put(key, value);
            }
        });
        admin.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        admin.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        admin.put(AdminClientConfig.CLIENT_ID_CONFIG, "reporting-lag-sampler");
        return admin;
    }

    /**
     * @param consumers library-built consumer factory
     * @return lifecycle-managed Admin client, closed on shutdown
     */
    @Bean(destroyMethod = "close")
    public Admin reportingAdmin(ConsumerFactory<String, byte[]> consumers) {
        return Admin.create(adminProperties(consumers));
    }
}
