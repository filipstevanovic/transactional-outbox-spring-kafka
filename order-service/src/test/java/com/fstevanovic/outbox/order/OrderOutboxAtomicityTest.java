package com.fstevanovic.outbox.order;

import com.fstevanovic.outbox.order.dto.OrderResponse;
import com.fstevanovic.outbox.order.dto.PlaceOrderRequest;
import com.fstevanovic.outbox.order.outbox.OutboxStore;
import com.fstevanovic.outbox.order.service.OrderService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

/** The order and its event are one atomic write: both exist or neither does. */
class OrderOutboxAtomicityTest extends IntegrationTestBase {

    @Autowired
    private OrderService orderService;
    @MockitoSpyBean
    private OutboxStore outboxStore;

    private static String customer() {
        return "customer-" + UUID.randomUUID();
    }

    private long orders(String customerId) {
        return jdbc.sql("SELECT count(*) FROM orders WHERE customer_id = :c").param("c", customerId)
                .query(Long.class).single();
    }

    private List<Map<String, Object>> events(String aggregateId) {
        return jdbc.sql("SELECT event_type, payload, published_at FROM outbox_event WHERE aggregate_id = :id ORDER BY seq")
                .param("id", aggregateId).query().listOfRows();
    }

    @Test
    void placingAnOrderWritesTheOrderAndItsEventTogether() {
        String customer = customer();

        OrderResponse order = orderService.placeOrder(new PlaceOrderRequest(customer, new BigDecimal("42.50")));

        assertThat(orders(customer)).isEqualTo(1);
        List<Map<String, Object>> events = events(order.id().toString());
        assertThat(events).hasSize(1);
        assertThat(events.get(0)).containsEntry("event_type", "OrderCreated").containsEntry("published_at", null);
        assertThat((String) events.get(0).get("payload")).contains(customer).contains(order.id().toString());
    }

    @Test
    void ifTheEventCannotBeWrittenTheOrderIsRolledBackToo() {
        String customer = customer();
        doThrow(new IllegalStateException("outbox write failed")).when(outboxStore).append(any(), any(), any(), any());

        assertThatThrownBy(() -> orderService.placeOrder(new PlaceOrderRequest(customer, BigDecimal.TEN)))
                .hasMessage("outbox write failed");

        assertThat(orders(customer)).isZero();
    }

    @Test
    void cancellingWritesASecondEventAndCancellingAgainWritesNone() {
        OrderResponse order = orderService.placeOrder(new PlaceOrderRequest(customer(), BigDecimal.ONE));

        orderService.cancelOrder(order.id());
        orderService.cancelOrder(order.id());

        assertThat(events(order.id().toString())).extracting(row -> row.get("event_type"))
                .containsExactly("OrderCreated", "OrderCancelled");
    }
}
