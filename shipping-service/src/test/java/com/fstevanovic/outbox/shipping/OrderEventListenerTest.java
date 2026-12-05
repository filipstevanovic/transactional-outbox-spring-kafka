package com.fstevanovic.outbox.shipping;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Messages travelling through a real broker into the real listener. */
class OrderEventListenerTest extends IntegrationTestBase {

    @Autowired
    private WebApplicationContext context;

    @Test
    void aMessageFromTheTopicBecomesAShipmentVisibleOverHttp() throws Exception {
        String order = UUID.randomUUID().toString();

        publish(order, UUID.randomUUID(), "OrderCreated", payload(order, "c-7", "99.90"));

        await().atMost(WAIT).until(() -> shipmentsOf(order) == 1);
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(context).build();
        mvc.perform(get("/shipments/" + order)).andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value("c-7")).andExpect(jsonPath("$.status").value("CREATED"));
    }

    @Test
    void theSameMessageSentTwiceIsHandledOnce() {
        String order = UUID.randomUUID().toString();
        UUID event = UUID.randomUUID();
        String body = payload(order, "c-1", "10.00");

        publish(order, event, "OrderCreated", body);
        publish(order, event, "OrderCreated", body);
        // A marker message after the duplicate: once it is processed, the duplicate certainly was too.
        String marker = UUID.randomUUID().toString();
        publish(marker, UUID.randomUUID(), "OrderCreated", payload(marker, "c-1", "1.00"));

        await().atMost(WAIT).until(() -> shipmentsOf(marker) == 1);
        assertThat(shipmentsOf(order)).isEqualTo(1);
        assertThat(processed(event)).isEqualTo(1);
    }

    @Test
    void createThenCancelEndsCancelled() {
        String order = UUID.randomUUID().toString();

        publish(order, UUID.randomUUID(), "OrderCreated", payload(order, "c-1", "10.00"));
        publish(order, UUID.randomUUID(), "OrderCancelled", payload(order, "c-1", "10.00"));

        await().atMost(WAIT).until(() -> "CANCELLED".equals(jdbc.sql("SELECT status FROM shipment WHERE order_id = :o")
                .param("o", order).query(String.class).optional().orElse(null)));
    }

    @Test
    void aPoisonMessageDoesNotBlockTheOnesBehindIt() {
        String poisonKey = UUID.randomUUID().toString();
        UUID poisonEvent = UUID.randomUUID();
        publish(poisonKey, poisonEvent, "OrderCreated", "this is not json");
        String good = UUID.randomUUID().toString();
        publish(good, UUID.randomUUID(), "OrderCreated", payload(good, "c-1", "3.00"));

        await().atMost(WAIT).until(() -> shipmentsOf(good) == 1);
        assertThat(shipmentsOf(poisonKey)).isZero();
        assertThat(processed(poisonEvent)).as("the failed attempts left no marker").isZero();
    }

    @Test
    void aMessageWithoutEventHeadersIsSkippedAndTheNextOneStillWorks() {
        String headerless = UUID.randomUUID().toString();
        publish(headerless, null, null, payload(headerless, "c-1", "2.00"));
        String good = UUID.randomUUID().toString();
        publish(good, UUID.randomUUID(), "OrderCreated", payload(good, "c-1", "3.00"));

        await().atMost(WAIT).until(() -> shipmentsOf(good) == 1);
        assertThat(shipmentsOf(headerless)).isZero();
    }

    @Test
    void anUnknownOrderHasNoShipment() throws Exception {
        MockMvcBuilders.webAppContextSetup(context).build().perform(get("/shipments/" + UUID.randomUUID()))
                .andExpect(status().is(HttpStatus.NOT_FOUND.value()));
    }
}
