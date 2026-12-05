package com.fstevanovic.outbox.order.service;

import com.fstevanovic.outbox.order.domain.Order;
import com.fstevanovic.outbox.order.domain.OrderStatus;
import com.fstevanovic.outbox.order.dto.OrderEvent;
import com.fstevanovic.outbox.order.dto.OrderResponse;
import com.fstevanovic.outbox.order.dto.PlaceOrderRequest;
import com.fstevanovic.outbox.order.exception.OrderNotFoundException;
import com.fstevanovic.outbox.order.outbox.OutboxStore;
import com.fstevanovic.outbox.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

/**
 * Every state change writes its event to the outbox <em>in the same transaction</em>. Nothing here
 * talks to Kafka: if the broker is down, orders are still accepted and the events wait in the
 * table. If the transaction rolls back, the event never existed.
 */
@Service
@RequiredArgsConstructor
public class OrderService {

    static final String AGGREGATE = "Order";

    private final OrderRepository orderRepository;
    private final OutboxStore outbox;
    private final JsonMapper jsonMapper;

    @Transactional
    public OrderResponse placeOrder(PlaceOrderRequest request) {
        Order order = orderRepository.save(new Order(request.customerId(), request.amount()));
        record(order, "OrderCreated");
        return OrderResponse.of(order);
    }

    @Transactional
    public OrderResponse cancelOrder(UUID id) {
        Order order = find(id);
        if (order.getStatus() != OrderStatus.CANCELLED) {
            order.setStatus(OrderStatus.CANCELLED);
            record(order, "OrderCancelled");
        }
        return OrderResponse.of(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID id) {
        return OrderResponse.of(find(id));
    }

    private Order find(UUID id) {
        return orderRepository.findById(id).orElseThrow(() -> new OrderNotFoundException(id));
    }

    private void record(Order order, String eventType) {
        String payload = jsonMapper.writeValueAsString(
                new OrderEvent(order.getId(), order.getCustomerId(), order.getAmount()));
        outbox.append(AGGREGATE, order.getId().toString(), eventType, payload);
    }
}
