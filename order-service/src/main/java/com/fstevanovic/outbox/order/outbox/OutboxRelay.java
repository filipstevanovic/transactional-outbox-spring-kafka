package com.fstevanovic.outbox.order.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Moves events from the outbox table to Kafka.
 * <p>
 * Delivery is <strong>at least once</strong>. A batch is published, acknowledged by the broker and
 * only then marked as published. If the process dies between the acknowledgement and the commit,
 * the events are sent again on the next poll; every message carries its event id in the
 * {@code event-id} header so consumers can drop the duplicates.
 */
@Slf4j
@Component
public class OutboxRelay {

    static final String EVENT_ID = "event-id";
    static final String EVENT_TYPE = "event-type";
    static final String AGGREGATE_TYPE = "aggregate-type";

    private final OutboxStore store;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxProperties properties;
    private final TransactionTemplate transaction;
    private final Counter published;
    private final Counter failed;

    public OutboxRelay(OutboxStore store, KafkaTemplate<String, String> kafka, OutboxProperties properties,
                       TransactionTemplate transaction, MeterRegistry meters) {
        this.store = store;
        this.kafka = kafka;
        this.properties = properties;
        this.transaction = transaction;
        this.published = meters.counter("outbox.published");
        this.failed = meters.counter("outbox.failed");
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval}")
    void poll() {
        if (properties.relayEnabled()) {
            drain();
        }
    }

    /** Publishes batches until the outbox is empty or a batch comes back short; never throws. */
    public void drain() {
        try {
            while (publishBatch() == properties.batchSize()) {
                // a full batch means there is probably more waiting: keep going without pausing
            }
        } catch (RuntimeException e) {
            log.warn("Outbox poll failed, will retry: {}", e.getMessage());
        }
    }

    /**
     * Publishes one batch and returns how many events were acknowledged by the broker. The rows stay
     * locked for the duration, which is what keeps other relays away from them.
     */
    public int publishBatch() {
        Integer count = transaction.execute(status -> {
            List<OutboxMessage> batch = store.lockNextBatch(properties.batchSize());
            if (batch.isEmpty()) {
                return 0;
            }

            // A batch holds at most one event per aggregate, so sending them concurrently cannot reorder anything.
            List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>();
            for (OutboxMessage message : batch) {
                sends.add(send(message));
            }

            List<UUID> acknowledged = new ArrayList<>();
            for (int i = 0; i < batch.size(); i++) {
                OutboxMessage message = batch.get(i);
                try {
                    sends.get(i).get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
                    acknowledged.add(message.id());
                } catch (Exception e) {
                    if (e instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    log.warn("Event {} ({}) not published, it stays pending: {}", message.id(),
                            message.eventType(), rootMessage(e));
                    store.recordFailure(message.id(), rootMessage(e));
                    failed.increment();
                }
            }
            store.markPublished(acknowledged);
            published.increment(acknowledged.size());
            return acknowledged.size();
        });
        return count == null ? 0 : count;
    }

    private CompletableFuture<SendResult<String, String>> send(OutboxMessage message) {
        ProducerRecord<String, String> record = new ProducerRecord<>(properties.topic(), message.aggregateId(),
                message.payload());
        record.headers().add(EVENT_ID, message.id().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add(EVENT_TYPE, message.eventType().getBytes(StandardCharsets.UTF_8));
        record.headers().add(AGGREGATE_TYPE, message.aggregateType().getBytes(StandardCharsets.UTF_8));
        try {
            return kafka.send(record);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private static String rootMessage(Throwable e) {
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}
