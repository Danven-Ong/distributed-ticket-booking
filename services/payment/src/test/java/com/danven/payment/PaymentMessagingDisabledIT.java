package com.danven.payment;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.payment.messaging.KafkaMessageListener;
import com.danven.payment.messaging.OutboxRelayWorker;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Default configuration: Kafka ingress is off even when a broker is reachable and a command is waiting, and the live
 * HTTP financial path is unchanged.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "payment.worker.enabled=false")
class PaymentMessagingDisabledIT {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.2");

    static {
        postgres.start();
        kafka.start();
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(COMMAND_TOPIC, 3, (short) 1), new NewTopic(RESULT_TOPIC, 3, (short) 1)))
                    .all()
                    .get(30, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        // Reachable broker and PLAINTEXT access: only the default enabled=false keeps the listener away.
        registry.add("payment.messaging.bootstrap", kafka::getBootstrapServers);
        registry.add("payment.messaging.security-protocol", () -> "PLAINTEXT");
    }

    @Autowired ApplicationContext context;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;
    @Autowired PaymentService payments;
    @LocalServerPort int port;

    @Test
    void defaultStartupHasNoKafkaParticipant() {
        assertThat(context.getEnvironment().getProperty("payment.messaging.enabled")).isEqualTo("false");
        assertThat(context.getBeansOfType(KafkaMessageListener.class)).isEmpty();
        assertThat(context.getBeansOfType(OutboxRelayWorker.class)).isEmpty();
        assertThat(context.getBeansOfType(PaymentMessageHandler.class)).isEmpty();
        assertThat(context.getBeansOfType(PaymentResultOutbox.class)).isEmpty();
        assertThat(context.containsBean("kafkaListenerContainerFactory")).isFalse();
    }

    @Test
    void waitingCommandIsNotConsumedAndHttpCheckoutStillWorks() throws Exception {
        UUID checkout = UUID.randomUUID(), id = UUID.randomUUID();
        var command = new Message(id, UUID.randomUUID(), "RequestPayment", 1, "booking", "checkout", checkout, 1,
                checkout, id, Instant.now(), new Payload(checkout,
                        new Purchase(100L, "SGD", Instant.now().plusSeconds(300), null),
                        null, null, null, null, null, null, null));
        try (var producer = new KafkaProducer<>(
                Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers()),
                new StringSerializer(),
                new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(COMMAND_TOPIC, checkout.toString(), json.writeValueAsBytes(command)))
                    .get(10, TimeUnit.SECONDS);
        }

        // Live HTTP path: create, replay and read are unchanged, and write no messaging rows.
        UUID httpCheckout = UUID.randomUUID(), key = UUID.randomUUID();
        String body = "{\"amountMinor\":100,\"currency\":\"SGD\",\"holdDeadline\":\"" + Instant.now().plusSeconds(300) + "\"}";
        assertThat(post(httpCheckout, key, body).statusCode()).isEqualTo(201);
        assertThat(post(httpCheckout, key, body).statusCode()).isEqualTo(200);
        String expired = "{\"amountMinor\":100,\"currency\":\"SGD\",\"holdDeadline\":\"" + Instant.now().minusSeconds(1) + "\"}";
        var rejected = post(UUID.randomUUID(), UUID.randomUUID(), expired);
        assertThat(rejected.statusCode()).isEqualTo(409);
        assertThat(rejected.body()).contains("DEADLINE_EXPIRED");
        UUID payment = payments.current("booking", httpCheckout).paymentId();
        payments.apply(payments.work(payment), new ProviderObservation(payment, 100, "SGD", "SUCCEEDED"));
        assertThat(payments.view("booking", payment).status()).isEqualTo("SUCCEEDED");

        Thread.sleep(5000);
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt", Long.class)).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.outbox", Long.class)).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM payment.operation", Long.class)).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM payment.checkout WHERE checkout_id=?", Long.class, checkout))
                .isZero();
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            var offsets = admin.listConsumerGroupOffsets("payment-workflows-v1")
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            assertThat(offsets).isEmpty();
        }
    }

    private HttpResponse<String> post(UUID checkout, UUID key, String body) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            return client.send(
                    HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/internal/v1/checkouts/" + checkout + "/attempts"))
                            .header("Authorization", "Bearer booking-payment-local")
                            .header("Idempotency-Key", key.toString())
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(body))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }
    }
}
