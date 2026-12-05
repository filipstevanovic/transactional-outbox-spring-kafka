package com.fstevanovic.outbox.order.outbox;

import com.fstevanovic.outbox.order.IntegrationTestBase;
import com.fstevanovic.outbox.order.dto.OrderResponse;
import com.fstevanovic.outbox.order.dto.PlaceOrderRequest;
import com.fstevanovic.outbox.order.service.OrderService;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;

/** The relay against a real broker: what is published, in which order, and what happens when things break. */
class OutboxRelayTest extends IntegrationTestBase {

    @Autowired
    private OrderService orderService;
    @Autowired
    private OutboxRelay relay;
    @Autowired
    private OutboxCleaner cleaner;
    @Autowired
    private MeterRegistry meters;
    @MockitoSpyBean
    private OutboxStore store;

    private OrderResponse order() {
        return orderService.placeOrder(new PlaceOrderRequest("customer-" + UUID.randomUUID(), BigDecimal.TEN));
    }

    private static String types(List<ConsumerRecord<String, String>> records) {
        return records.stream().map(r -> header(r, "event-type")).collect(Collectors.joining(","));
    }

    @Test
    void publishesPendingEventsWithTheEventIdAsHeaderAndTheOrderIdAsKey() {
        OrderResponse first = order();
        OrderResponse second = order();
        Set<String> keys = Set.of(first.id().toString(), second.id().toString());

        int published = relay.publishBatch();

        assertThat(published).isEqualTo(2);
        assertThat(pendingCount()).isZero();
        List<ConsumerRecord<String, String>> records = readTopic(keys::contains, 2);
        assertThat(records).hasSize(2);
        for (ConsumerRecord<String, String> record : records) {
            String id = jdbc.sql("SELECT id FROM outbox_event WHERE aggregate_id = :k").param("k", record.key())
                    .query(String.class).single();
            assertThat(header(record, "event-id")).isEqualTo(id);
            assertThat(header(record, "event-type")).isEqualTo("OrderCreated");
            assertThat(header(record, "aggregate-type")).isEqualTo("Order");
            assertThat(record.value()).contains(record.key());
        }
    }

    @Test
    void anEmptyOutboxPublishesNothing() {
        assertThat(relay.publishBatch()).isZero();
    }

    @Test
    void eventsOfOneOrderAreHeldBackUntilTheEarlierOneIsPublished() {
        OrderResponse order = order();
        orderService.cancelOrder(order.id());

        int firstBatch = relay.publishBatch();
        int secondBatch = relay.publishBatch();

        assertThat(firstBatch).as("only the head event of the order is eligible").isEqualTo(1);
        assertThat(secondBatch).isEqualTo(1);
        assertThat(types(readTopic(order.id().toString()::equals, 2))).isEqualTo("OrderCreated,OrderCancelled");
    }

    @Test
    void whenTheBrokerIsDownOrdersAreStillAcceptedAndTheEventsWaitUntilItIsBack() {
        pauseBroker();
        OrderResponse order;
        int whileDown;
        try {
            order = order();
            whileDown = relay.publishBatch();
        } finally {
            unpauseBroker();
        }

        assertThat(whileDown).isZero();
        Map<String, Object> row = jdbc.sql("SELECT attempts, last_error, published_at FROM outbox_event WHERE aggregate_id = :id")
                .param("id", order.id().toString()).query().singleRow();
        assertThat(row.get("published_at")).isNull();
        assertThat((Integer) row.get("attempts")).isEqualTo(1);
        assertThat((String) row.get("last_error")).isNotBlank();

        assertThat(awaitPublished()).isEqualTo(1);
        assertThat(pendingCount()).isZero();
        // The request may already have reached the broker before it froze, so the event can arrive twice.
        // That is the at-least-once contract: what matters is that it is always the same event id.
        List<ConsumerRecord<String, String>> records = readTopic(order.id().toString()::equals, 1);
        assertThat(records).isNotEmpty();
        assertThat(records.stream().map(r -> header(r, "event-id")).distinct()).hasSize(1);
    }

    @Test
    void ifTheProcessDiesAfterThePublishTheEventIsSentAgainWithTheSameEventId() {
        OrderResponse order = order();
        doThrow(new IllegalStateException("crash before commit")).doCallRealMethod()
                .when(store).markPublished(anyCollection());

        assertThatThrownBy(relay::publishBatch).hasMessage("crash before commit");
        assertThat(pendingCount()).as("not marked, so it is still pending").isEqualTo(1);
        relay.publishBatch();

        List<ConsumerRecord<String, String>> records = readTopic(order.id().toString()::equals, 2);
        assertThat(records).as("at-least-once: the same event twice").hasSize(2);
        assertThat(header(records.get(0), "event-id")).isEqualTo(header(records.get(1), "event-id"));
    }

    @Test
    void twoRelaysRunningTogetherPublishEverythingOnceAndInOrder() throws Exception {
        int orders = 30;
        Set<String> keys = new HashSet<>();
        for (int i = 0; i < orders; i++) {
            OrderResponse order = order();
            orderService.cancelOrder(order.id());
            keys.add(order.id().toString());
        }

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<?>> relays = new ArrayList<>();
            for (int r = 0; r < 2; r++) {
                relays.add(pool.submit(() -> {
                    long deadline = System.currentTimeMillis() + 60_000;
                    while (pendingCount() > 0 && System.currentTimeMillis() < deadline) {
                        relay.publishBatch();
                    }
                }));
            }
            for (Future<?> f : relays) {
                f.get(90, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(pendingCount()).isZero();
        List<ConsumerRecord<String, String>> records = readTopic(keys::contains, orders * 2);
        assertThat(records).as("every event exactly once: nothing lost, nothing doubled").hasSize(orders * 2);
        for (String key : keys) {
            List<ConsumerRecord<String, String>> ofOrder = records.stream().filter(r -> r.key().equals(key)).toList();
            assertThat(types(ofOrder)).as("order of the events of %s", key).isEqualTo("OrderCreated,OrderCancelled");
        }
    }

    @Test
    void drainPublishesEverythingPendingEvenAcrossSeveralBatches() {
        for (int i = 0; i < 10; i++) {
            order();
        }

        relay.drain();

        assertThat(pendingCount()).as("10 events with a batch size of 7").isZero();
    }

    @Test
    void drainSurvivesAFailureAndTheEventsStayPending() {
        order();
        doThrow(new IllegalStateException("database down")).when(store).lockNextBatch(7);

        relay.drain();

        org.mockito.Mockito.reset(store);
        assertThat(pendingCount()).isEqualTo(1);
    }

    @Test
    void publishedRowsAreDeletedOnlyAfterTheRetentionPeriod() {
        order();
        order();
        relay.publishBatch();
        jdbc.sql("UPDATE outbox_event SET published_at = now() - interval '8 days' WHERE seq = (SELECT min(seq) FROM outbox_event)")
                .update();

        int deleted = cleaner.cleanUp();

        assertThat(deleted).isEqualTo(1);
        assertThat(jdbc.sql("SELECT count(*) FROM outbox_event").query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void thePendingGaugeReportsTheBacklog() {
        order();
        order();

        assertThat(meters.get("outbox.pending").gauge().value()).isEqualTo(2.0);
        relay.publishBatch();
        assertThat(meters.get("outbox.pending").gauge().value()).isZero();
    }

    // --- helpers -----------------------------------------------------------------------------------

    private static void pauseBroker() {
        KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
    }

    private static void unpauseBroker() {
        KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
    }

    /** After the broker is back the producer needs a moment to reconnect: retry like the real poller would. */
    private int awaitPublished() {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
        int published = 0;
        while (published == 0 && System.currentTimeMillis() < deadline) {
            published = relay.publishBatch();
        }
        return published;
    }
}
