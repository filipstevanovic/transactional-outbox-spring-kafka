package com.fstevanovic.outbox.order.outbox;

import java.util.UUID;

/** A row of the outbox table that still has to be published. */
public record OutboxMessage(UUID id, long seq, String aggregateType, String aggregateId, String eventType,
                            String payload, int attempts) {
}
