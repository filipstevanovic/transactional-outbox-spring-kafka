package com.fstevanovic.outbox.shipping.store;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class ShipmentStore {

    private final JdbcClient jdbc;

    /** A second shipment for the same order is silently ignored (the order id is unique). */
    public void create(String orderId, String customerId, BigDecimal amount) {
        jdbc.sql("""
                        INSERT INTO shipment (id, order_id, customer_id, amount, status)
                        VALUES (:id, :orderId, :customerId, :amount, 'CREATED')
                        ON CONFLICT (order_id) DO NOTHING""")
                .param("id", UUID.randomUUID())
                .param("orderId", orderId)
                .param("customerId", customerId)
                .param("amount", amount)
                .update();
    }

    public void cancel(String orderId) {
        jdbc.sql("UPDATE shipment SET status = 'CANCELLED' WHERE order_id = :orderId")
                .param("orderId", orderId)
                .update();
    }

    public Optional<Shipment> findByOrderId(String orderId) {
        return jdbc.sql("SELECT id, order_id, customer_id, amount, status FROM shipment WHERE order_id = :orderId")
                .param("orderId", orderId)
                .query((rs, row) -> new Shipment(rs.getObject("id", UUID.class), rs.getString("order_id"),
                        rs.getString("customer_id"), rs.getBigDecimal("amount"), rs.getString("status")))
                .optional();
    }

    public long count() {
        return jdbc.sql("SELECT count(*) FROM shipment").query(Long.class).single();
    }
}
