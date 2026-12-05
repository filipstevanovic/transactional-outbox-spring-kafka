package com.fstevanovic.outbox.order.config;

import com.fstevanovic.outbox.order.outbox.OutboxProperties;
import com.fstevanovic.outbox.order.outbox.OutboxStore;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.clients.admin.NewTopic;

import java.time.Clock;

@Configuration
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    /** Three partitions: events of one order share a key, so they stay in order within a partition. */
    @Bean
    public NewTopic ordersTopic(OutboxProperties properties) {
        return TopicBuilder.name(properties.topic()).partitions(3).replicas(1).build();
    }

    /** The number to alert on: events waiting to be published. It grows when the broker is down. */
    @Bean
    public Gauge pendingGauge(MeterRegistry registry, OutboxStore store) {
        return Gauge.builder("outbox.pending", store, OutboxStore::countPending)
                .description("Events written to the outbox that are not yet published")
                .register(registry);
    }
}
