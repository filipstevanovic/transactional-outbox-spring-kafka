package com.fstevanovic.outbox.shipping.handler;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final OrderEventHandler handler;

    @KafkaListener(topics = "${app.topics.orders}")
    public void onMessage(@Payload String payload,
                          @Header(name = "event-id", required = false) byte[] eventId,
                          @Header(name = "event-type", required = false) byte[] eventType) {
        if (eventId == null || eventType == null) {
            // Not from the relay: without an event id there is no way to deduplicate it.
            throw new IllegalArgumentException("Message without event-id / event-type header");
        }
        handler.handle(UUID.fromString(new String(eventId)), new String(eventType), payload);
    }
}
