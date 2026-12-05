package com.fstevanovic.outbox.order.dto;

import com.fstevanovic.outbox.order.domain.Order;
import com.fstevanovic.outbox.order.domain.OrderStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderResponse(UUID id, String customerId, BigDecimal amount, OrderStatus status, Instant createdAt) {

    public static OrderResponse of(Order order) {
        return new OrderResponse(order.getId(), order.getCustomerId(), order.getAmount(), order.getStatus(),
                order.getCreatedAt());
    }
}
