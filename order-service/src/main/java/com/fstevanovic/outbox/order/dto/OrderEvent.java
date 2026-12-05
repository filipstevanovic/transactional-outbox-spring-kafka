package com.fstevanovic.outbox.order.dto;

import java.math.BigDecimal;
import java.util.UUID;

/** The payload of the events on the topic. The event type travels in a header. */
public record OrderEvent(UUID orderId, String customerId, BigDecimal amount) {
}
