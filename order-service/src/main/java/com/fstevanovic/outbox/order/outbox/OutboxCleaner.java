package com.fstevanovic.outbox.order.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;

/** Published rows are only kept for a while (for debugging); without this the table grows forever. */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxCleaner {

    private final OutboxStore store;
    private final OutboxProperties properties;
    private final Clock clock;

    @Scheduled(fixedDelayString = "PT1H", initialDelayString = "PT1M")
    void scheduled() {
        if (properties.relayEnabled()) {
            cleanUp();
        }
    }

    public int cleanUp() {
        int deleted = store.deletePublishedBefore(Instant.now(clock).minus(properties.retention()));
        if (deleted > 0) {
            log.info("Deleted {} published outbox rows older than {}", deleted, properties.retention());
        }
        return deleted;
    }
}
