package com.fstevanovic.outbox.order;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;

/**
 * A real PostgreSQL and a real Kafka broker in Docker, started once per JVM and shared by every test
 * class. The relay is switched off ({@code app.outbox.relay-enabled=false}) so tests drive it by hand and
 * stay deterministic. Needs a running Docker daemon.
 */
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
        registry.add("app.outbox.relay-enabled", () -> "false");
        // Fail fast when the broker is paused, so the tests do not wait for the production timeouts.
        registry.add("spring.kafka.producer.properties.max.block.ms", () -> "2000");
        registry.add("spring.kafka.producer.properties.request.timeout.ms", () -> "2000");
        registry.add("spring.kafka.producer.properties.delivery.timeout.ms", () -> "4000");
        registry.add("app.outbox.batch-size", () -> "7");
    }

    @Autowired
    protected JdbcClient jdbc;

    @BeforeEach
    void cleanOutbox() {
        // The relay takes whatever is pending, so every test starts from an empty outbox.
        jdbc.sql("DELETE FROM outbox_event").update();
    }

    protected long pendingCount() {
        return jdbc.sql("SELECT count(*) FROM outbox_event WHERE published_at IS NULL").query(Long.class).single();
    }

    /**
     * Reads the topic from the beginning and returns the records whose key matches, waiting until at
     * least {@code expected} arrived and then a little longer, so unexpected extras (duplicates) show up too.
     */
    protected static List<ConsumerRecord<String, String>> readTopic(Predicate<String> keyFilter, int expected) {
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.currentTimeMillis() + 30_000;
            long quietUntil = 0;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    if (keyFilter.test(record.key())) {
                        found.add(record);
                    }
                }
                if (found.size() >= expected) {
                    if (quietUntil == 0) {
                        quietUntil = System.currentTimeMillis() + 2_000;
                    } else if (System.currentTimeMillis() > quietUntil) {
                        break;
                    }
                }
            }
        }
        return found;
    }

    protected static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
