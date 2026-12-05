package com.fstevanovic.outbox.shipping.store;

import java.math.BigDecimal;
import java.util.UUID;

public record Shipment(UUID id, String orderId, String customerId, BigDecimal amount, String status) {
}
