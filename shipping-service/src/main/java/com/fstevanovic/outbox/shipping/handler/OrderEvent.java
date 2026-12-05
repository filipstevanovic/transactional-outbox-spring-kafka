package com.fstevanovic.outbox.shipping.handler;

import java.math.BigDecimal;
import java.util.UUID;

/** The contract with the order service: the payload of the messages on the topic. */
public record OrderEvent(UUID orderId, String customerId, BigDecimal amount) {
}
