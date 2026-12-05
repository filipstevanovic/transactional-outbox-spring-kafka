package com.fstevanovic.outbox.shipping;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

/** A real PostgreSQL and a real Kafka broker, shared by all test classes. Needs a running Docker daemon. */
@SpringBootTest
@DirtiesContext
public abstract class IntegrationTestBase {

    public static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");
    public static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.1");
    public static final String TOPIC = "orders.events";

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    protected JdbcClient jdbc;

    /** Sends a message the way the order service's relay does, headers included. */
    protected static void publish(String key, UUID eventId, String eventType, String payload) {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, payload);
            if (eventId != null) {
                record.headers().add("event-id", eventId.toString().getBytes(StandardCharsets.UTF_8));
            }
            if (eventType != null) {
                record.headers().add("event-type", eventType.getBytes(StandardCharsets.UTF_8));
            }
            producer.send(record);
            producer.flush();
        }
    }

    protected static String payload(String orderId, String customer, String amount) {
        return "{\"orderId\":\"%s\",\"customerId\":\"%s\",\"amount\":%s}".formatted(orderId, customer, amount);
    }

    protected long shipmentsOf(String orderId) {
        return jdbc.sql("SELECT count(*) FROM shipment WHERE order_id = :o").param("o", orderId).query(Long.class).single();
    }

    protected long processed(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM processed_event WHERE event_id = :e").param("e", eventId).query(Long.class).single();
    }

    protected static final Duration WAIT = Duration.ofSeconds(30);
}
