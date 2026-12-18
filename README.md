# Real-Time Retail Order & Inventory Management System

This is a local-first learning project that demonstrates how Apache Kafka can coordinate a small retail order workflow.

The planned workflow is:

1. A REST API accepts an order.
2. The order is saved and an `OrderCreated` event is published to Kafka.
3. Inventory reserves stock safely, or rejects the order.
4. A local payment simulator succeeds or fails.
5. The order is confirmed or cancelled, and failed payments release stock.
6. An analytics consumer records simple business metrics.

The project uses free, local tools only. No cloud account, API key, paid service, or real payment provider is required.

## Current status

Phase 6.5 is implemented (hybrid LLM stockout prediction via free-tier Groq/OpenRouter APIs). The optional Streamlit/frontend dashboard remains deferred.
See [docs/PROGRESS.md](docs/PROGRESS.md) for the verified environment and phase history.

## Planned technology

- Python
- FastAPI
- Apache Kafka in Docker Desktop using KRaft mode
- PostgreSQL in Docker Desktop
- SQLAlchemy and psycopg
- pytest

Application code and infrastructure will be added incrementally after each phase is reviewed.

## Phase 2 — Python producer and consumer

Install the pinned Kafka client into the project virtual environment:

```powershell
& .\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

With Kafka running, start the consumer in one PowerShell terminal:

```powershell
& .\.venv\Scripts\python.exe app\kafka_consumer.py
```

For a bounded test that exits after one valid JSON event:

```powershell
& .\.venv\Scripts\python.exe app\kafka_consumer.py --max-messages 1
```

In a second terminal, send an order event:

```powershell
& .\.venv\Scripts\python.exe app\kafka_producer.py --order-id ORD-1002 --product-id SHOE-001 --quantity 2
```

The consumer prints the JSON event, partition, and offset. Stop it with `Ctrl+C`.

The scripts use `localhost:9092` and the `orders` topic by default. These values can be changed without editing code:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
$env:KAFKA_ORDERS_TOPIC = "orders"
$env:KAFKA_CONSUMER_GROUP = "phase2-order-consumer"
```

The producer serializes a Python dictionary as JSON before sending it. The consumer decodes the bytes from Kafka and parses the JSON back into a Python value. A consumer group gives the consumer a named position in the topic, so restarting it demonstrates offset behavior.

## Phase 1 — Run Kafka locally

Start the single-node Kafka broker from PowerShell:

```powershell
docker compose up -d
docker compose ps
```

Create and inspect the learning topic:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic orders --bootstrap-server localhost:9092
```

Send one test message. The command stays open until you type a message and press `Enter`; press `Ctrl+C` afterward:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --topic orders --bootstrap-server localhost:9092
```

Read the message from the beginning of the topic:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic orders --bootstrap-server localhost:9092 --from-beginning --max-messages 1
```

Stop Kafka when finished:

```powershell
docker compose down
```

## Phase 3 — PostgreSQL and the Order API

Copy the example configuration if you want to override the documented local defaults:

```powershell
Copy-Item .env.example .env
```

Start Kafka and PostgreSQL:

```powershell
docker compose up -d
docker compose ps
```

Start the FastAPI application from PowerShell:

```powershell
& .\.venv\Scripts\python.exe -m uvicorn app.order_service.main:app --reload --port 8000
```

Open the interactive API documentation at <http://localhost:8000/docs>.

Create an order:

```powershell
$body = @{ product_id = "SHOE-001"; quantity = 2 } | ConvertTo-Json
$response = Invoke-RestMethod -Method Post -Uri http://localhost:8000/orders -ContentType "application/json" -Body $body
$response
```

Retrieve it using the returned `order_id`:

```powershell
Invoke-RestMethod -Method Get -Uri "http://localhost:8000/orders/$($response.order_id)"
```

The API saves the order with `PENDING` status, commits the database transaction, and then publishes an `OrderCreated` event to Kafka. If Kafka publishing fails after the commit, the API returns `503`; the order can remain `PENDING`. This intentional limitation will be addressed with an outbox pattern in a later reliability phase.

### Phase 3 explained simply

Before this phase, we could send messages to Kafka manually. We could not yet accept a real order through an HTTP endpoint or save it permanently.

This phase adds the first small application workflow:

1. You send `product_id` and `quantity` to `POST /orders`.
2. FastAPI checks that the request is valid. For example, quantity `0` is rejected.
3. SQLAlchemy translates Python objects into SQL and saves the order in PostgreSQL.
4. The new order starts with status `PENDING`. It means the order exists, but inventory and payment have not been processed yet.
5. After the database commit succeeds, the API creates an `OrderCreated` JSON event and sends it to Kafka.
6. Later services will listen to that event. This API does not call inventory or payment directly.
7. `GET /orders/{order_id}` reads the saved row back from PostgreSQL.

The files have deliberately small responsibilities:

- `database.py` creates the database connection and gives each request a session.
- `models.py` describes the PostgreSQL `orders` table as a Python class.
- `schemas.py` describes the JSON accepted and returned by the API.
- `main.py` defines the HTTP endpoints, saves orders, and publishes the Kafka event.
- `docker-compose.yml` runs Kafka and PostgreSQL locally.
- `.env.example` documents local settings without storing secrets.

The libraries each have one main job: FastAPI handles HTTP, Pydantic validates JSON, SQLAlchemy handles database work, psycopg connects Python to PostgreSQL, and `confluent-kafka` sends the event to Kafka.

Expected successful response:

```json
{
  "order_id": "ORD-...",
  "product_id": "SHOE-001",
  "quantity": 2,
  "status": "PENDING",
  "created_at": "2026-12-14T...Z"
}
```

The phase is accepted when PostgreSQL and Kafka are healthy, the API creates and retrieves an order, invalid input is rejected, and the matching `OrderCreated` event can be read from Kafka. A known limitation is that the database commit and Kafka publish are separate operations; a later reliability phase will introduce an outbox pattern.

## Phase 4 — Inventory reservation

Seed the sample products:

```powershell
& .\.venv\Scripts\python.exe -m app.inventory_service.seed
```

Start the inventory consumer in a separate terminal:

```powershell
& .\.venv\Scripts\python.exe -m app.inventory_service.consumer
```

Then publish an order using the Phase 2 producer or create one through the Phase 3 API. The inventory consumer reads `OrderCreated` from Kafka and publishes the result to the `stock-events` topic.

For a bounded test, use:

```powershell
& .\.venv\Scripts\python.exe -m app.inventory_service.consumer --offset-reset latest --max-messages 1
```

### Phase 4 explained simply

Inventory is the system's stockkeeper. PostgreSQL stores the real quantity; Kafka only carries messages about what happened.

When an order event arrives, the consumer asks PostgreSQL to subtract the requested quantity only if enough units are still available. This happens in one conditional database update. If the update changes one row, the reservation succeeded and the service publishes `StockReserved`. If it changes no rows, there was not enough stock and it publishes `StockRejected`.

The `inventory_processed_events` table stores each incoming event ID. If Kafka delivers the same event again, the consumer sees that ID and skips the stock update. This is called **idempotency**: processing the same event twice has the same business effect as processing it once.

Files added:

- `app/inventory_service/seed.py` creates sample products.
- `app/inventory_service/consumer.py` reserves stock and publishes the result.
- `InventoryItem` in `app/order_service/models.py` stores product quantities.
- `ProcessedInventoryEvent` in `app/order_service/models.py` prevents duplicate reservations.

Phase 4 is accepted when available stock is reserved, insufficient stock is rejected, concurrent updates are protected by the conditional SQL update, and replaying an event ID does not reserve stock twice. A later phase will add tests and more failure recovery; publishing the stock result is still a separate operation from the inventory transaction.

## Phase 5 — Payment simulation and order lifecycle

### What was added

- Orders now include `payment_should_succeed` for deterministic local tests.
- A payment consumer reads `StockReserved` events.
- Successful payment changes the order to `CONFIRMED`.
- Failed payment changes the order to `CANCELLED`.
- Failed payment emits a compensation event, and inventory publishes `StockReleased` after restoring stock.
- Payment and release processing are idempotent, so duplicate events do not repeat business effects.

### How it works in simple language

There is no real payment gateway. The Boolean `payment_should_succeed` field acts as a pretend payment result. A value of `true` confirms the order. A value of `false` cancels the order and sends a message asking inventory to return the reserved units.

The event flow is:

```text
OrderCreated
    ↓
StockReserved
    ↓
PaymentSucceeded → CONFIRMED

or

PaymentFailed → StockReleased → CANCELLED
```

Run the payment consumer:

```powershell
& .\.venv\Scripts\python.exe -m app.payment_service.consumer
```

Create a successful order:

```powershell
$body = @{ product_id = "BOOK-001"; quantity = 1; payment_should_succeed = $true } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8000/orders -ContentType "application/json" -Body $body
```

Create a failed-payment order:

```powershell
$body = @{ product_id = "SHOE-001"; quantity = 1; payment_should_succeed = $false } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8000/orders -ContentType "application/json" -Body $body
```

Retrieve the order with `GET /orders/{order_id}` and check the `status` field. The expected terminal statuses are `CONFIRMED` and `CANCELLED`.

Phase 5 was verified with successful confirmation, failed-payment cancellation, stock restoration, duplicate-event protection, and Python compilation. Database updates and Kafka publishing are still separate operations; retry and outbox reliability work is deferred to Phase 7.

The next approval gate is Phase 6: analytics and a local dashboard.

## Phase 6 — Analytics backend only

This phase intentionally does **not** add Streamlit or another frontend. The independent analytics consumer and JSON API are enough to learn how multiple Kafka consumers can build a read model from the same events.

Start the analytics consumer:

```powershell
& .\.venv\Scripts\python.exe -m app.analytics_service.consumer
```

Start the read-only metrics API in another terminal:

```powershell
& .\.venv\Scripts\python.exe -m uvicorn app.analytics_service.api:app --port 8001
Invoke-RestMethod http://localhost:8001/analytics
```

Example response:

```json
{
  "total_orders": 1,
  "confirmed_orders": 1,
  "rejected_orders": 0,
  "cancelled_orders": 0,
  "sales_total": "25.00"
}
```

The analytics consumer listens independently to `orders`, `stock-events`, and `payment-events`. It converts events into aggregate counters stored in PostgreSQL. Its processed-event table makes replaying the same event safe. `sales_total` uses `unit_price * quantity` from successful payment events; older events without a price contribute zero.

Phase 6 was verified with aggregation, sales calculation, duplicate-event protection, and the `/analytics` endpoint. The frontend dashboard is explicitly postponed until a later approval.

## Phase 6.5 — Hybrid LLM stockout prediction

This phase adds an LLM-powered stockout predictor that combines deterministic inventory and demand velocity metrics from PostgreSQL with an OpenAI-compatible free-tier LLM API (**Groq** or **OpenRouter**) to identify which item is likely to go out of stock next.

### Configuration

Copy `.env.example` to `.env` and add your free Groq or OpenRouter API key locally (never commit `.env`):

```powershell
Copy-Item .env.example .env
```

Key settings in `.env`:

- `LLM_BASE_URL` (`https://api.groq.com/openai/v1` for Groq, or `https://openrouter.ai/api/v1` for OpenRouter)
- `LLM_API_KEY` (your free-tier API key)
- `LLM_MODEL` (e.g., `llama-3.1-8b-instant` on Groq, or a `:free` model on OpenRouter)
- `STOCKOUT_ALERT_THRESHOLD` (default `3` units)
- `LLM_ALERT_COOLDOWN_SECONDS` (default `60` seconds between event-driven alerts)

### How it works

1. **Event-driven tracking & alerts:** `app/analytics_service/consumer.py` tracks per-product order and reservation counters in `product_stock_stats`. When a `StockReserved` event leaves a product at or below `STOCKOUT_ALERT_THRESHOLD` (or when `StockRejected` occurs), it generates a prediction (respecting `LLM_ALERT_COOLDOWN_SECONDS`), saves it to `stockout_predictions`, prints `[STOCKOUT ALERT] ...`, and publishes a `StockoutPredicted` event to `stockout-alerts`.
2. **On-demand API:** `app/analytics_service/api.py` exposes:
   - `GET /analytics/stockout-prediction` (supports `?refresh=false` to reuse a recent prediction)
   - `GET /analytics/stockout-alerts?limit=10`
3. **Graceful fallback:** If `LLM_API_KEY` is missing or the external API is rate-limited/unreachable, the predictor returns a deterministic ranking labeled `"source": "deterministic_fallback"` so the pipeline stays operational.

### Commands

```powershell
& .\.venv\Scripts\python.exe -m pytest
& .\.venv\Scripts\python.exe -m uvicorn app.analytics_service.api:app --port 8001
Invoke-RestMethod http://localhost:8001/analytics/stockout-prediction
Invoke-RestMethod http://localhost:8001/analytics/stockout-alerts
```

Kafka concepts introduced in this phase:

- **Broker:** the Kafka server that stores and serves messages.
- **Topic:** a named stream of messages; this project starts with `orders`.
- **Partition:** an ordered log within a topic. This learning topic has one partition.
- **Producer:** a program that writes messages to a topic.
- **Consumer:** a program that reads messages from a topic.
- **Offset:** a consumer's position in a partition, similar to a bookmark.

## Local setup

From PowerShell in this directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python --version
```

Later phases will add their own dependencies and verification commands. Do not start Kafka or PostgreSQL yet.
