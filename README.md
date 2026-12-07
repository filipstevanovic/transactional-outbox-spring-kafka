# transactional-outbox-spring-kafka

[![CI](https://github.com/filipstevanovic/transactional-outbox-spring-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/filipstevanovic/transactional-outbox-spring-kafka/actions/workflows/ci.yml)

The **transactional outbox** pattern with Spring Boot, PostgreSQL and Kafka: how to change your
database *and* tell the rest of the world about it, without a distributed transaction and without
ever doing one and not the other.

## The problem

```java
orderRepository.save(order);          // 1. commit to the database
kafka.send("orders.events", event);   // 2. tell everyone else
```

There is no transaction spanning both. If the process dies between the two lines, the order exists and
nobody ever hears about it. Swap the lines and you can announce an order that was then rolled back.
Retrying does not help: the retry state lives in the very process that just died.

## The solution

```
 order-service                                                        shipping-service
┌────────────────────────────────────┐                              ┌───────────────────────────┐
│ POST /orders                       │                              │ @KafkaListener            │
│   ┌─ one DB transaction ─────────┐ │   relay: poll, send,         │   ┌─ one DB transaction ─┐│
│   │ INSERT INTO orders           │ │   wait for the broker's ack, │   │ INSERT processed_event││
│   │ INSERT INTO outbox_event     │ │   only then mark published   │   │ INSERT shipment       ││
│   └──────────────────────────────┘ │ ───────► orders.events ────► │   └───────────────────────┘│
│ PostgreSQL :5432                   │      (Kafka, key = order id) │ PostgreSQL :5433          │
└────────────────────────────────────┘                              └───────────────────────────┘
```

1. **Write the event in the same transaction as the data.** `OrderService.placeOrder` saves the order and
   appends a row to `outbox_event`. Both commit or neither does.
2. **A relay publishes the rows.** `OutboxRelay` reads pending rows, sends them to Kafka, waits for the
   broker's acknowledgement and only then marks them published.
3. **The consumer deduplicates.** The relay is *at least once*: a crash after the broker acknowledged but
   before the mark is committed sends the event again. Every message carries its `event-id` header, and
   `shipping-service` records it in `processed_event` in the same transaction as its own effect.

At-least-once delivery plus an idempotent consumer gives an exactly-once *effect*. (There is no
exactly-once *delivery*; see [kafka-delivery-guarantees](https://github.com/filipstevanovic/kafka-delivery-guarantees).)

## Design notes

**Ordering per order.** Events of one order must arrive in order (`OrderCancelled` after `OrderCreated`).
The relay reads with

```sql
SELECT ... FROM outbox_event e
WHERE e.published_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM outbox_event earlier
                  WHERE earlier.aggregate_id = e.aggregate_id
                    AND earlier.published_at IS NULL AND earlier.seq < e.seq)
ORDER BY e.seq LIMIT :n
FOR UPDATE OF e SKIP LOCKED
```

`SKIP LOCKED` lets several relay instances run side by side without publishing the same row. The
`NOT EXISTS` makes a later event eligible only after every earlier one of the same order is published,
so a batch never contains two events for the same key and sending them concurrently cannot reorder them.
Kafka's own per-partition ordering (the key is the order id) does the rest.

**Failure handling.** If Kafka is down, `POST /orders` still returns `201`: the event waits in the table,
`attempts` and `last_error` are recorded, and the `outbox.pending` gauge shows the backlog. Producer
timeouts are deliberately short (`max.block.ms`, `request.timeout.ms`, `delivery.timeout.ms`) so a dead
broker does not hold row locks for minutes. When Kafka returns, the backlog drains by itself.

**A timed-out send can still have arrived.** A request that timed out on the client may have reached the
broker anyway, and the next attempt sends it again. That is the same at-least-once contract, and the
reason the `event-id` header exists.

**Housekeeping.** `OutboxCleaner` deletes published rows older than `app.outbox.retention` (7 days).

## Run it

Needs Java 25 and Docker.

```bash
docker compose up -d            # Kafka (KRaft) + one PostgreSQL per service
./mvnw -B package -DskipTests
java -jar order-service/target/order-service-1.0.0.jar &
java -jar shipping-service/target/shipping-service-1.0.0.jar &
```

```bash
curl -s -H 'Content-Type: application/json' -d '{"customerId":"cust-1","amount":120.50}' localhost:8081/orders
curl -s localhost:8082/shipments/<order id>
```

### What a broker outage looks like

This is real output from running the two services against the compose stack. Kafka was stopped
(`docker stop outbox-kafka`), then two orders were placed and one of them cancelled:

```
POST /orders  -> HTTP 201      # Kafka is down, the order is accepted anyway
POST /orders  -> HTTP 201
outbox.pending = 3

   event_type   | attempts | published |                       err
----------------+----------+-----------+-------------------------------------------------
 OrderCreated   |        0 | t         |
 OrderCreated   |        1 | f         | TimeoutException: Expiring 1 record(s) for orders.events-1:6...
 OrderCreated   |        1 | f         | TimeoutException: Expiring 1 record(s) for orders.events-2:6...
 OrderCancelled |        0 | f         |         <- held back: its OrderCreated is not published yet
GET /shipments/<order 3>  -> 404       # shipping has heard nothing
```

After `docker start outbox-kafka`, with no manual step:

```
 OrderCreated   |        0 | t
 OrderCreated   |        2 | t
 OrderCreated   |        1 | t
 OrderCancelled |        0 | t

GET /shipments/<order 2> -> "status":"CANCELLED"   # created, then cancelled, in order
GET /shipments/<order 3> -> "status":"CREATED"
```

## Tests

`./mvnw verify` runs 29 tests against a real PostgreSQL and a real Kafka broker (Testcontainers) and
fails below 80% line coverage per module.

| What is proven | Test |
|---|---|
| Order and event are written together; if the event write fails, the order is rolled back | `OrderOutboxAtomicityTest` |
| Events carry the order id as key and the event id as header | `OutboxRelayTest` |
| With Kafka paused, nothing is lost and nothing is published; after resuming it is delivered | `OutboxRelayTest` |
| A crash after the send but before the mark re-sends the *same* event id | `OutboxRelayTest` |
| Two relays working concurrently: every event exactly once, per-order order preserved | `OutboxRelayTest` |
| The same event twice has one effect; a failed event leaves no "seen" marker | `OrderEventHandlerTest` |
| A poison message and a message without headers do not block the ones behind them | `OrderEventListenerTest` |

I checked that these tests can fail by breaking the code on purpose: removing `@Transactional` from
`placeOrder`, deleting the `NOT EXISTS` clause, and removing `@Transactional` from the consumer's handler
each turn the matching tests red.

## Known limitations

- **Polling, not change data capture.** The relay polls every 500 ms, so there is a small latency floor and
  constant light load on the database. Debezium reading the write-ahead log removes both, at the cost of
  running Kafka Connect.
- **One event per order per batch.** The ordering rule means a burst of events for a single order is
  published one poll at a time. Throughput across many orders is unaffected.
- **No dead-letter topic.** The consumer retries a failing message twice and then logs and skips it. A real
  system would park it in a DLT.
- **`seq` is assigned at insert, not at commit.** Two concurrent transactions writing events for the *same*
  order could commit in the opposite order of their `seq`, and the relay might publish the later event first.
  `Order` has no `@Version` either, so two simultaneous cancels can both write an `OrderCancelled` (harmless
  here, the consumer is idempotent). For one order this needs two concurrent writers, which is rare, but
  closing it properly means optimistic locking on the aggregate or locking the order row before writing.
- **The relay holds a database connection while it waits for Kafka.** The rows stay locked during the send,
  bounded by the short producer timeouts (about 6 s). With the broker down, every poll ties up one pooled
  connection for that long; size the pool accordingly.
- **Duplicates reach Kafka.** The guarantee is at-least-once; deduplication is the consumer's job.
- **Outbox rows are not partitioned or archived**, only deleted after the retention period.
- **No authentication** on either service, and a single broker with replication factor 1.

---

Built by [Filip Stevanović](https://fstevanovic.com).
