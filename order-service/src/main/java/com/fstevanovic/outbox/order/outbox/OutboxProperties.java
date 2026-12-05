package com.fstevanovic.outbox.order.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param topic        where the events are published
 * @param batchSize    most events the relay publishes per poll
 * @param pollInterval pause between polls
 * @param sendTimeout  how long the relay waits for the broker to acknowledge a batch
 * @param retention    how long published rows are kept before the cleaner deletes them
 * @param relayEnabled switches the scheduled relay and cleaner off (tests drive them by hand)
 */
@ConfigurationProperties(prefix = "app.outbox")
public record OutboxProperties(String topic, int batchSize, Duration pollInterval, Duration sendTimeout,
                               Duration retention, boolean relayEnabled) {
}
