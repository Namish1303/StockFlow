# Apache Kafka in StockFlow

This guide explains what Kafka does in this project, how the order workflow uses it, and how to describe the important Kafka concepts.

## The short explanation

StockFlow uses Apache Kafka as an event broker between its backend services. When an order is saved, the Order API publishes an `OrderCreated` event. Other services read that event independently: Inventory reserves stock, Payment simulates an outcome, and Analytics updates its read model.

The services communicate through events rather than making direct HTTP calls to one another. PostgreSQL remains the source of truth for orders and inventory; Kafka carries the events that announce changes.

The React frontend does not connect to Kafka. It calls the FastAPI endpoints, and the backend services use Kafka.

## The local Kafka setup

- Docker Compose runs one Apache Kafka broker using `apache/kafka:4.4.0`.
- It uses KRaft, Kafka's built-in metadata mode, so this setup does not need ZooKeeper.
- The broker is available to local programs at `localhost:9092`.
- The `kafka-data` Docker volume persists broker data when the container is stopped.
- This single-broker setup is for local learning and development, not high availability. A single broker cannot provide broker failover or replicated data.
- The `orders` topic is created in the documented setup with one partition and replication factor one. The Compose file starts Kafka but does not run a topic-creation job.

Relevant configuration is in [`docker-compose.yml`](../docker-compose.yml).

## Kafka vocabulary

| Term | Meaning | In StockFlow |
|---|---|---|
| **Broker** | A Kafka server that accepts, stores, and serves records. | The `stockflow-kafka` Docker container. |
| **Cluster** | One or more brokers working together. | The local project currently runs a one-broker cluster. |
| **Producer** | An application that writes records to Kafka. | The Order API, Inventory service, and Payment service. |
| **Consumer** | An application that subscribes to topics and reads records. | Inventory, Payment, and Analytics services. |
| **Topic** | A named stream of related records. | `orders`, `stock-events`, and `payment-events`. |
| **Record / message** | One key-value entry written to a topic, often with headers and a timestamp. | A JSON event such as `OrderCreated`. |
| **Key** | An optional record value Kafka uses to choose a partition. Records with the same key are routed consistently while the partition layout is unchanged. | Producers use the order ID as the key. |
| **Partition** | An ordered, append-only log within a topic. | The documented `orders` topic has one partition. Ordering is guaranteed within a partition, not across different partitions. |
| **Replication factor** | How many broker copies Kafka keeps for each partition. | The documented `orders` topic uses replication factor one, so it has no replica on another broker. |
| **Offset** | A record's sequential position in one partition. | A consumer group's bookmark for how far it has read. |
| **Consumer group** | Consumers sharing a group ID; Kafka divides assigned partitions among them. | Each backend role has its own group ID, so each role can independently read the events it needs. |
| **Bootstrap server** | An address a Kafka client uses to find the broker. | `localhost:9092` for the local Python services. |
| **Serialization** | Converting application data to bytes for transport and back again on receipt. | Producers use JSON; consumers decode UTF-8 and parse JSON. |

Kafka topics are not ordinary queues where reading a message removes it. Kafka retains records according to topic/broker retention settings, independently of whether a consumer has read them. Consumers track their own positions using offsets.

## Producers, consumers, and topics in this application

| Component | Role | Reads | Writes |
|---|---|---|---|
| Order API (`app/order_service/main.py`) | Producer | — | `orders` |
| Inventory service (`app/inventory_service/consumer.py`) | Consumer and producer | `orders`, `payment-events` | `stock-events` |
| Payment service (`app/payment_service/consumer.py`) | Consumer and producer | `stock-events` | `payment-events` |
| Analytics service (`app/analytics_service/consumer.py`) | Independent consumer | `orders`, `stock-events`, `payment-events` | — |
| Learning producer (`app/kafka_producer.py`) | Producer | — | `orders` |
| Learning consumer (`app/kafka_consumer.py`) | Consumer | `orders` | — |

The full workflow looks like this:

```text
Client
  │ POST /orders
  ▼
Order API ── OrderCreated ──▶ orders topic
                                  │
                                  ▼
                         Inventory consumer
                          ├─ reserves stock in PostgreSQL
                          └─ StockReserved or StockRejected
                                      │
                                      ▼
                              stock-events topic
                                      │
                                      ▼
                           Payment consumer
                            ├─ PaymentSucceeded ──┐
                            └─ PaymentFailed ─────┤
                                                  ▼
                                         payment-events topic
                                                  │
                                  ┌───────────────┴──────────────┐
                                  ▼                              ▼
                          Inventory consumer              Analytics consumer
                           releases stock on                updates its metrics
                           PaymentFailed
```

Analytics also independently reads `orders` and `stock-events`. A message read by Inventory is still available to the Analytics consumer group.

### Step-by-step order flow

1. A client submits an order to the Order API.
2. The API validates the product and quantity, looks up the catalog price, and saves the order as `PENDING` in PostgreSQL.
3. After the database commit, the API publishes an `OrderCreated` record to `orders`, using the order ID as the Kafka key.
4. The Inventory consumer reads `OrderCreated`. It conditionally decrements stock in PostgreSQL only if enough units remain, then publishes `StockReserved` or `StockRejected` to `stock-events`.
5. The Payment consumer reads `stock-events` and acts only on `StockReserved`. The payment is simulated from the order's `payment_should_succeed` setting. It changes the order to `CONFIRMED` or `CANCELLED`, then publishes `PaymentSucceeded` or `PaymentFailed` to `payment-events`.
6. On `PaymentFailed`, Inventory restores the reserved units and publishes `StockReleased` to `stock-events`.
7. Analytics reads events from all three topics. It handles `OrderCreated`, `StockRejected`, `PaymentSucceeded`, and `PaymentFailed`; it ignores unsupported types such as `StockReserved` and `StockReleased`. It uses persisted orders to rebuild metrics, so Kafka events alone do not determine the sales total.

The workflow is asynchronous: the HTTP request can return while the order is still `PENDING`. Later consumers update the order as the event moves through the system. The application does not use a real payment gateway.

## What an event looks like

The Order API publishes JSON with a unique event ID, event type, time, order ID, and a payload:

```json
{
  "event_id": "unique-id",
  "event_type": "OrderCreated",
  "occurred_at": "2026-12-16T10:00:00+00:00",
  "order_id": "ORD-ABC123",
  "payload": {
    "product_id": "BOOK-001",
    "quantity": 1,
    "unit_price": "356.00",
    "payment_should_succeed": true
  }
}
```

The event is a statement that something happened, not a command sent directly to another service. The service that receives it decides how to react.

Events used by the current workflow:

- `OrderCreated` — the Order API accepted and saved an order.
- `StockReserved` — Inventory reserved the requested quantity.
- `StockRejected` — Inventory could not reserve stock.
- `PaymentSucceeded` — the payment simulation succeeded.
- `PaymentFailed` — the payment simulation failed; Inventory uses this to release stock.
- `StockReleased` — Inventory reports that reserved stock was restored.

The phase-two learning script (`app/kafka_producer.py`) emits a simpler, flat `OrderCreated` payload. The Inventory consumer accepts both that learning format and the nested payload used by the API.

### What the client code does

A producer creates a Kafka `Producer`, calls `produce()` with a topic, key, and serialized value, then calls `flush()` so pending sends can finish before the process continues or exits. The Order API also checks the delivery callback and returns an error if Kafka does not accept the event.

A consumer creates a Kafka `Consumer` with a `group.id`, subscribes to one or more topics, and repeatedly calls `poll()` for the next available record. It decodes the JSON value, checks the event type, applies its business logic, and closes the consumer when stopped.

## Consumer groups, offsets, and replay

### Consumer groups

Every production consumer role has its own group ID by default:

- Inventory: `inventory-service`
- Payment: `payment-service`
- Analytics: `analytics-service`
- The phase-two demo consumer: `phase2-order-consumer`

Group IDs can be overridden with the corresponding `KAFKA_*_GROUP` environment variables. A group has its own offsets. This is why Inventory processing an order does not prevent Analytics from reading that same order event.

If multiple instances run in the same group, Kafka assigns topic partitions among them so they can share the work. With only one partition, that group can actively process that partition on only one consumer instance at a time. More partitions can allow more parallelism, but ordering is only guaranteed within each partition.

If group members join or leave, or the partition assignments change, Kafka rebalances the group's partitions among its consumers.

### Offsets and starting position

An offset is like a bookmark for a consumer group in a partition. On restart, a group normally continues from its committed position. The `auto.offset.reset` setting is used when the group has no valid committed position:

- `earliest` starts at the oldest retained record.
- `latest` starts with records arriving after the consumer starts.

The learning consumer uses `earliest`. Inventory, Payment, and Analytics also default to `earliest` and support a `--offset-reset` option. Inventory can additionally take its default from `KAFKA_OFFSET_RESET`. Consumers do not explicitly call Kafka's `commit()` method; the Kafka client configuration controls offset commits.

Replaying records is useful for rebuilding a read model or recovering from some failures. It can also deliver an event more than once, so handlers should be safe to repeat.

### Delivery semantics

Kafka systems are often described as providing **at-most-once**, **at-least-once**, or **exactly-once** processing. These describe how a system handles delivery and processing around failures; they are not automatic guarantees that all application databases and services update exactly once.

StockFlow does not implement end-to-end exactly-once processing across Kafka and PostgreSQL. It uses unique `event_id` values and database deduplication to make several business handlers safe when an event is delivered again, but its database writes and Kafka publishes are separate operations.

### Duplicate handling in StockFlow

Inventory, Payment, and Analytics store processed event IDs in PostgreSQL tables. If the same event is received again, those handlers avoid repeating the corresponding business effect. This is called **idempotent processing**: processing one event multiple times has the same business outcome as processing it once.

Idempotency helps with duplicate delivery, but it does not by itself make a database transaction and a Kafka publish one atomic operation.

## Why use Kafka here?

Kafka demonstrates useful event-driven architecture patterns in a small retail workflow:

1. **Loose coupling:** The Order API publishes an event without knowing the implementation details of Inventory, Payment, or Analytics.
2. **Independent consumers:** Each service can subscribe to the topics it needs. Analytics can observe the same events without taking work away from Inventory.
3. **Asynchronous work:** Order processing continues after the HTTP request; consumers handle inventory and payment separately.
4. **Buffering:** If a consumer is temporarily stopped, records can remain in Kafka for it to read later, subject to retention and broker availability.
5. **Replay:** A consumer group can read retained history again, which is useful for recovery and rebuilding derived data.
6. **Independent scaling:** Consumer instances in the same group can divide partitions among themselves, within the limits of the topic's partition count.
7. **A clear event history:** Events provide a stream of facts such as order creation, stock reservation, and payment outcome.

These are architectural benefits; the current local, single-broker project is a learning setup and does not provide production-grade availability by itself.

## Reliability boundaries and what is not implemented

It is important to explain what Kafka does **not** guarantee for this application:

- **PostgreSQL and Kafka are written separately.** The Order API commits the order before publishing `OrderCreated`. If publishing fails, the API reports an error, but the order may remain `PENDING` without an event.
- **Other services also update PostgreSQL and publish follow-up events separately.** A process failure between those steps can leave a database change without its corresponding Kafka event.
- **There is no transactional outbox yet.** An outbox would save the event in the same database transaction as the business change, then publish it reliably.
- **There is no custom retry or dead-letter-topic flow.** Malformed JSON is logged or skipped by consumers; the project does not route failed records to a dead-letter topic.
- **Kafka transactions are not used.** The project does not atomically combine Kafka input offsets, Kafka output records, and PostgreSQL updates.
- **The local broker is a single node with replication factor one for the documented `orders` topic.** There is no broker redundancy or failover.
- **Topic retention and production security are not customized here.** The local setup is intended for development, not public exposure.

These are possible future improvements, not features currently provided by the code.

## Configuration and where to find the code

The default bootstrap address and topic names can be overridden with environment variables:

| Setting | Default | Used for |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker address for Python clients. |
| `KAFKA_ORDERS_TOPIC` | `orders` | Order creation events. |
| `KAFKA_STOCK_TOPIC` | `stock-events` | Inventory reservation, rejection, and release events. |
| `KAFKA_PAYMENT_TOPIC` | `payment-events` | Payment outcome events. |
| `KAFKA_INVENTORY_GROUP` | `inventory-service` | Inventory consumer offsets. |
| `KAFKA_PAYMENT_GROUP` | `payment-service` | Payment consumer offsets. |
| `KAFKA_ANALYTICS_GROUP` | `analytics-service` | Analytics consumer offsets. |
| `KAFKA_CONSUMER_GROUP` | `phase2-order-consumer` | Learning consumer offsets. |
| `KAFKA_OFFSET_RESET` | `earliest` | Inventory's default start position when its group has no committed offset. |

Main implementation files:

- [`app/order_service/main.py`](../app/order_service/main.py) — creates orders and publishes `OrderCreated`.
- [`app/inventory_service/consumer.py`](../app/inventory_service/consumer.py) — reserves/releases stock and publishes stock events.
- [`app/payment_service/consumer.py`](../app/payment_service/consumer.py) — simulates payment and publishes payment results.
- [`app/analytics_service/consumer.py`](../app/analytics_service/consumer.py) — independently consumes business events.
- [`app/kafka_producer.py`](../app/kafka_producer.py) and [`app/kafka_consumer.py`](../app/kafka_consumer.py) — small learning examples for sending and reading an order event.
- [`docker-compose.yml`](../docker-compose.yml) — local Kafka broker configuration.

## Useful local commands

Run these from the repository root in PowerShell.

Start Kafka:

```powershell
docker compose up -d kafka
docker compose ps
```

List topics and inspect the order topic:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic orders --bootstrap-server localhost:9092
```

Read a few retained order events from the beginning:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic orders --bootstrap-server localhost:9092 --from-beginning --max-messages 3
```

Run the backend consumers in separate PowerShell terminals:

```powershell
& .\.venv\Scripts\python.exe -m app.inventory_service.consumer
```

```powershell
& .\.venv\Scripts\python.exe -m app.payment_service.consumer
```

```powershell
& .\.venv\Scripts\python.exe -m app.analytics_service.consumer
```

Stop an individual consumer with `Ctrl+C`.

## Presentation-ready summary

> In StockFlow, Kafka is the event backbone between the order, inventory, payment, and analytics services. Producers publish JSON events to named topics, and consumer groups read those topics independently using offsets. The Order API publishes `OrderCreated`; Inventory reserves stock and emits a result; Payment reacts to a successful reservation and publishes a simulated outcome; Inventory releases stock after a failed payment; and Analytics reads the same event streams to update metrics. Kafka decouples these services and supports asynchronous processing and replay, while PostgreSQL remains the source of truth. This local project demonstrates the pattern, but it does not yet include production features such as an outbox, custom retries, dead-letter topics, or a redundant broker cluster.
