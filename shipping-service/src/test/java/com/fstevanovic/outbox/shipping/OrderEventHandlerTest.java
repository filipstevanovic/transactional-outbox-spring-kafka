package com.fstevanovic.outbox.shipping;

import com.fstevanovic.outbox.shipping.handler.OrderEventHandler;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The handler on its own, without Kafka in the way: the idempotency rules. */
class OrderEventHandlerTest extends IntegrationTestBase {

    @Autowired
    private OrderEventHandler handler;

    private String status(String orderId) {
        return jdbc.sql("SELECT status FROM shipment WHERE order_id = :o").param("o", orderId).query(String.class).single();
    }

    @Test
    void anEventDeliveredTwiceHasTheEffectOnce() {
        String order = UUID.randomUUID().toString();
        UUID event = UUID.randomUUID();
        String body = payload(order, "c-1", "10.00");

        boolean first = handler.handle(event, "OrderCreated", body);
        boolean second = handler.handle(event, "OrderCreated", body);

        assertThat(first).isTrue();
        assertThat(second).isFalse();
        assertThat(shipmentsOf(order)).isEqualTo(1);
        assertThat(processed(event)).isEqualTo(1);
    }

    @Test
    void cancellingMarksTheShipmentCancelled() {
        String order = UUID.randomUUID().toString();
        handler.handle(UUID.randomUUID(), "OrderCreated", payload(order, "c-1", "10.00"));

        handler.handle(UUID.randomUUID(), "OrderCancelled", payload(order, "c-1", "10.00"));

        assertThat(status(order)).isEqualTo("CANCELLED");
    }

    @Test
    void twoDifferentEventsForTheSameOrderCreateOnlyOneShipment() {
        String order = UUID.randomUUID().toString();

        handler.handle(UUID.randomUUID(), "OrderCreated", payload(order, "c-1", "10.00"));
        handler.handle(UUID.randomUUID(), "OrderCreated", payload(order, "c-1", "10.00"));

        assertThat(shipmentsOf(order)).isEqualTo(1);
    }

    @Test
    void anEventThatFailsIsNotMarkedAsHandledSoARedeliveryCanSucceed() {
        UUID event = UUID.randomUUID();

        assertThatThrownBy(() -> handler.handle(event, "OrderCreated", "not json")).isInstanceOf(RuntimeException.class);

        assertThat(processed(event)).as("the marker is rolled back with the failed effect").isZero();
        String order = UUID.randomUUID().toString();
        assertThat(handler.handle(event, "OrderCreated", payload(order, "c-1", "5.00"))).isTrue();
        assertThat(shipmentsOf(order)).isEqualTo(1);
    }

    @Test
    void anUnknownEventTypeIsRecordedAndIgnored() {
        UUID event = UUID.randomUUID();
        String order = UUID.randomUUID().toString();

        assertThat(handler.handle(event, "SomethingNew", payload(order, "c-1", "1.00"))).isTrue();

        assertThat(shipmentsOf(order)).isZero();
        assertThat(processed(event)).isEqualTo(1);
    }
}
