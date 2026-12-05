package com.fstevanovic.outbox.shipping.handler;

import com.fstevanovic.outbox.shipping.store.ProcessedEvents;
import com.fstevanovic.outbox.shipping.store.ShipmentStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

/**
 * The relay delivers at least once, so every event can arrive more than once. The "seen it" marker and
 * the effect are written in <em>one</em> transaction: either both happen or neither does, so a crash
 * can neither lose an event nor apply it twice.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventHandler {

    private final ProcessedEvents processedEvents;
    private final ShipmentStore shipments;
    private final JsonMapper jsonMapper;

    /** @return false if the event had already been handled and was skipped */
    @Transactional
    public boolean handle(UUID eventId, String eventType, String payload) {
        if (!processedEvents.markFirstTime(eventId)) {
            log.info("Event {} ({}) already handled, skipping", eventId, eventType);
            return false;
        }

        OrderEvent event = jsonMapper.readValue(payload, OrderEvent.class);
        switch (eventType) {
            case "OrderCreated" -> shipments.create(event.orderId().toString(), event.customerId(), event.amount());
            case "OrderCancelled" -> shipments.cancel(event.orderId().toString());
            default -> log.warn("Ignoring event {} of unknown type {}", eventId, eventType);
        }
        return true;
    }
}
