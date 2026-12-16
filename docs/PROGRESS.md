# Project Progress

## Phase 0 — Project definition and local environment

### Goal

Confirm that the project can be developed locally with free tools before adding Kafka or application code.

### Completed checks

- Existing repository inspected; the supplied brief is preserved.
- Git repository already exists on branch `main`.
- Working tree was clean before Phase 0 changes.
- Python 3.12.9 is available through `python`.
- Docker 29.9.3 is installed.
- Docker Compose v5.7.0 is installed.
- `.venv` was created successfully and its interpreter reports Python 3.12.9.

### Files created

- `.gitignore` for virtual environments, generated files, local configuration, data, and IDE files.
- `README.md` with the project goal, planned workflow, and initial setup.
- `docs/PROGRESS.md` with phase status and verification notes.

### Commands used

```powershell
git status --short --branch
git log -1 --oneline
python --version
docker --version
docker compose version
```

### Phase 0 verification

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python --version
docker info
```

The final command confirms that Docker Desktop's engine is running, not only that the CLI is installed.

Verified successfully: Docker server version `29.9.3`. The check required the elevated execution path because the sandbox could not access Docker's named pipe directly.

### Result

Phase 0 is complete. Docker Desktop's engine was verified at server version `29.9.3`.

## Phase 1 — Run Kafka locally and learn the basics

### Goal

Provide a local event broker and demonstrate the basic producer → topic → consumer flow before writing Python services.

### Planned changes

- Add a single-node Apache Kafka broker using the official `apache/kafka:4.4.0` JVM image.
- Use KRaft mode; ZooKeeper is intentionally not added.
- Expose Kafka on `localhost:9092` for future Python programs.
- Persist local Kafka data in a Docker-managed volume.
- Verify the `orders` topic and a test message using Kafka's command-line tools.

### Files changed

- `docker-compose.yml`
- `README.md`
- `docs/PROGRESS.md`

### Verification commands

```powershell
docker compose up -d
docker compose ps
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic orders --bootstrap-server localhost:9092
```

Then run the producer and consumer commands in `README.md`.

### Verification results

- `docker compose ps` reported `Up (healthy)` for `stockflow-kafka`.
- Kafka image: `apache/kafka:4.4.0`.
- Topic `orders` was created successfully.
- Topic description reported 1 partition, replication factor 1, leader 1, and ISR 1.
- Test message `phase-1-test-message` was produced and consumed successfully.

### Acceptance checklist

- [x] Kafka container starts and remains healthy.
- [x] `orders` can be created and described.
- [x] A test message can be produced and consumed.
- [x] The broker, topic, partition, producer, consumer, and offset concepts are documented in `README.md`.

### Result

Phase 1 is complete. The local Kafka broker is running and the basic message flow is verified.

## Phase 2 — Python producer and consumer

### Goal

Send and receive the same `OrderCreated` JSON event from Python, so the project can move from Kafka CLI experiments to application code.

### Planned changes

- Pin and install the `confluent-kafka` Python client.
- Add a producer that creates and sends one JSON order event.
- Add a consumer that reads and prints JSON order events.
- Allow bounded verification with `--max-messages` while keeping continuous consumption as the default.
- Use a consumer group and show partition/offset information.
- Handle connection errors, invalid JSON, and `Ctrl+C` shutdown.

### Files changed

- `requirements.txt`
- `app/kafka_producer.py`
- `app/kafka_consumer.py`
- `README.md`
- `docs/PROGRESS.md`

### Dependency decision

`confluent-kafka==2.16.2` was selected and installed in `.venv`. PyPI lists it as the current stable release and it supports Python 3.12.

### Verification commands

```powershell
& .\.venv\Scripts\python.exe -m pip install -r requirements.txt
& .\.venv\Scripts\python.exe -m compileall app
& .\.venv\Scripts\python.exe app\kafka_consumer.py
& .\.venv\Scripts\python.exe app\kafka_producer.py --order-id ORD-1002 --product-id SHOE-001 --quantity 2
```

Run the consumer and producer in separate terminals. Expected output includes the JSON event and Kafka partition/offset details.

### Acceptance checklist

- [ ] The consumer starts and waits for events.
- [x] The consumer starts and waits for events.
- [x] The producer publishes a JSON event visible in the consumer.
- [x] The consumer displays the event's partition and offset.
- [x] A bounded `--max-messages 1` run exits without hanging.
- [x] Restarting the same consumer group resumed at offset 4 and consumed the next event.

### Verification results

- `compileall` passed for the `app` directory.
- `confluent-kafka` version `2.16.2` is installed in `.venv`.
- The producer delivered `ORD-RETRY-001` to partition 0, offset 4.
- The consumer read the event as JSON and printed its partition and offset.
- The second run with the same group resumed at offset 4, demonstrating committed offset behavior.

### Known limitation

The topic contains the three plain-text messages created during Phase 1. The Python consumer reports those earlier records as invalid JSON and continues. A fresh topic or a later cleanup step can remove those learning messages; no data was deleted during this phase.

### Result

Phase 2 is complete. Python can publish and consume JSON Kafka events locally.

### Next step

After the acceptance checklist is verified and reviewed, request approval before Phase 3: the PostgreSQL database and Order API.

## Phase 3 — Database and Order API

### Goal

Accept real order requests over HTTP, persist them in PostgreSQL, and publish an `OrderCreated` event after the database transaction succeeds.

### Planned changes

- Add PostgreSQL 18.7 to Docker Compose.
- Add SQLAlchemy and psycopg database access.
- Add a simple `orders` table with `PENDING` status.
- Add FastAPI `POST /orders`, `GET /orders/{order_id}`, and `/health` endpoints.
- Validate request and response data with Pydantic.
- Publish `OrderCreated` to Kafka after the order commit.
- Document the database/Kafka consistency limitation; do not add the outbox pattern yet.

### Files changed

- `docker-compose.yml`
- `.env.example`
- `requirements.txt`
- `app/__init__.py`
- `app/order_service/__init__.py`
- `app/order_service/database.py`
- `app/order_service/models.py`
- `app/order_service/schemas.py`
- `app/order_service/main.py`
- `README.md`
- `docs/PROGRESS.md`

### Dependency decisions

- `fastapi==0.168.0`
- `uvicorn==0.56.0`
- `SQLAlchemy==2.1.10`
- `psycopg[binary]==3.3.10`

All are installed in `.venv`. The `binary` extra provides a local psycopg build suitable for Windows development.

### Verification commands

```powershell
docker compose up -d
docker compose ps
& .\.venv\Scripts\python.exe -m compileall -q app
& .\.venv\Scripts\python.exe -m uvicorn app.order_service.main:app --port 8000
```

Then create and retrieve an order using the PowerShell commands in `README.md`. Confirm the corresponding event with the Phase 2 consumer or Kafka CLI.

### Acceptance checklist

- [x] PostgreSQL container starts and remains healthy.
- [x] API starts locally.
- [x] `POST /orders` creates a `PENDING` order in PostgreSQL.
- [x] The response includes an order ID.
- [x] `GET /orders/{order_id}` retrieves the saved order.
- [x] The corresponding `OrderCreated` event is visible in Kafka.
- [x] Invalid quantities are rejected by Pydantic validation.

### Verification results

- `docker compose ps` reported healthy Kafka and PostgreSQL containers.
- Python syntax compilation passed for `app`.
- `POST /orders` returned order `ORD-AC869305FD8C` with `PENDING` status.
- `GET /orders/ORD-AC869305FD8C` returned the saved order.
- Quantity `0` was rejected with HTTP `422`.
- Kafka partition 0 offset 5 contained the matching `OrderCreated` JSON event.

### Result

Phase 3 is complete. The Order API persists orders in PostgreSQL and publishes their creation events to Kafka.

### Simple explanation

The Order API is the system's front door. A client sends a product and quantity. FastAPI validates the JSON, SQLAlchemy saves a `PENDING` order in PostgreSQL, and the API then publishes an `OrderCreated` JSON message to Kafka. The order service does not call inventory directly; future services will react to the Kafka event independently. A client can use the order ID to read the saved row through `GET /orders/{order_id}`.

FastAPI handles HTTP, Pydantic checks request data, SQLAlchemy maps Python objects to SQL, psycopg connects to PostgreSQL, and `confluent-kafka` publishes the event. The database and Kafka operations are still separate, so the outbox pattern is intentionally deferred.

### Phase 3 handoff

Phase 3 has been implemented and verified. The next phase requires explicit approval: Phase 4 will add inventory data and safe, atomic stock reservation.

### Known limitation

The database commit and Kafka publish are separate operations. A database commit can succeed even if Kafka publishing fails. The outbox pattern is intentionally deferred to Phase 7.

## Phase 4 — Inventory service and stock reservation

### Goal

Prevent overselling by making PostgreSQL the source of truth for quantities and reserving stock with an atomic conditional update.

### What was built

- `InventoryItem` table with product ID, name, and available quantity.
- `ProcessedInventoryEvent` table keyed by incoming Kafka event ID.
- Seed command with `SHOE-001`, `BOOK-001`, and `BAG-001`.
- Inventory consumer for `OrderCreated` events.
- `StockReserved` and `StockRejected` events on `stock-events`.
- `--max-messages` and `--offset-reset` options for bounded local verification.

### Simple explanation

The consumer receives an order and asks PostgreSQL to subtract the requested quantity only when the current quantity is large enough. PostgreSQL performs that conditional update atomically, so two consumers cannot both claim the same final units. The consumer records the original event ID in a separate table. A replayed event ID is ignored, which prevents duplicate stock deductions.

### Files changed

- `app/inventory_service/__init__.py`
- `app/inventory_service/seed.py`
- `app/inventory_service/consumer.py`
- `app/order_service/models.py`
- `README.md`
- `docs/PROGRESS.md`

### Verification commands

```powershell
& .\.venv\Scripts\python.exe -m compileall -q app
& .\.venv\Scripts\python.exe -m app.inventory_service.seed
& .\.venv\Scripts\python.exe -m app.inventory_service.consumer --offset-reset latest --max-messages 1
```

### Verification results

- `BAG-001` quantity changed from 2 to 0 and produced `StockReserved`.
- A second `BAG-001` order produced `StockRejected` with `INSUFFICIENT_STOCK`.
- The same event ID delivered twice produced one reservation and one duplicate skip.
- Two simultaneous reservations against one `CONCURRENT-001` unit produced one `StockReserved` and one `StockRejected`; remaining quantity was 0.
- Final quantities were `BAG-001 = 0` and `SHOE-001 = 9`.
- `git diff --check` passes.

### Acceptance checklist

- [x] An available order reserves stock.
- [x] An unavailable order is rejected.
- [x] The database update is conditional on sufficient quantity.
- [x] Duplicate event IDs do not reserve stock twice.
- [x] Result events are visible on Kafka topic `stock-events`.

### Known limitation

The inventory database transaction and publishing of `StockReserved` or `StockRejected` are separate operations. The event may need a retry/outbox strategy if publishing fails after the stock transaction commits. Reliability improvements are deferred to Phase 7.

### Result

Phase 4 is complete. Inventory reservation, rejection, and duplicate protection were verified locally.

### Next step

After review and approval, proceed to Phase 5: payment simulation and the full order lifecycle.

## Phase 5 — Payment simulation and order lifecycle

### Goal

Complete or cancel orders based on a deterministic local payment result and release stock when payment fails.

### What was built

- `payment_should_succeed` on orders for deterministic tests.
- Payment consumer for `StockReserved` events.
- `PaymentSucceeded` and `PaymentFailed` events on `payment-events`.
- `CONFIRMED`, `CANCELLED`, and `PAYMENT_PENDING` order transitions.
- Inventory compensation for `PaymentFailed`, producing `StockReleased`.
- Payment idempotency records using PostgreSQL `ON CONFLICT DO NOTHING` with `RETURNING`.

### Verification results

- Successful API order `ORD-460B6AB737AD` reached `CONFIRMED` and emitted `PaymentSucceeded`.
- Bounded in-process failure flow produced `StockReserved`, `PaymentFailed`, and `StockReleased`.
- The failed order ended `CANCELLED`; stock was restored to quantity 8.
- Python compilation passed after the idempotency race fix.

### Simple explanation

Payment is simulated by reading the order's Boolean test field. A true value confirms the order. A false value cancels it and sends a failure event. Inventory listens for that failure event and adds the reserved quantity back exactly once.

### Known limitation

Database updates and Kafka publishing are still separate operations. Retry and outbox reliability work remains deferred to Phase 7.

### Result

Phase 5 is complete. The local workflow can confirm successful orders and compensate failed payments.

### Next step

After review and approval, proceed to Phase 6: analytics and the local dashboard.

## Phase 6 — Analytics backend (frontend deferred)

### Scope decision

The user explicitly chose not to build the optional Streamlit/frontend dashboard at this time. This phase implements the independent analytics consumer and a read-only JSON metrics API only.

### What was built

- `AnalyticsMetric` aggregate table in PostgreSQL.
- `ProcessedAnalyticsEvent` idempotency table.
- Analytics consumer for `orders`, `stock-events`, and `payment-events`.
- Read-only `GET /analytics` endpoint on port 8001.
- `unit_price` on orders so confirmed sales can be calculated.

### Simple explanation

Analytics is a separate reader of the same Kafka events. It does not change orders or inventory. Its metrics are rebuilt from persisted orders, so sales only include confirmed orders and cannot include an event without a matching order. Processed event IDs still prevent duplicate refreshes.

### Files changed

- `app/analytics_service/__init__.py`
- `app/analytics_service/models.py`
- `app/analytics_service/consumer.py`
- `app/analytics_service/api.py`
- `app/order_service/database.py`
- `app/order_service/models.py`
- `app/order_service/schemas.py`
- `app/order_service/main.py`
- `app/payment_service/consumer.py`
- `README.md`
- `docs/PROGRESS.md`

### Verification results

- Analytics counted one order and one successful payment.
- Sales calculation produced `25.00` from `12.50 × 2`.
- Replaying the payment event returned `False` and did not increment metrics.
- `GET http://localhost:8001/analytics` returned JSON metrics successfully.
- Python compilation and `git diff --check` passed.

### Acceptance checklist

- [x] New order/payment events update analytics.
- [x] Metrics include total, confirmed, rejected, cancelled, and sales total.
- [x] Duplicate analytics events do not double-count.
- [x] Metrics are exposed through a local API.
- [x] No frontend was added, per user decision.

### Known limitation

Analytics is a basic near-real-time read model, not enterprise BI. Metrics are reconciled from order records when the API starts and when a supported event arrives.

### Result

Phase 6 is complete within the backend-only scope. The optional frontend dashboard is deferred.

## Catalog pricing and order-linked analytics

- Added the requested INR demo prices to the seeded catalog.
- Existing zero-price orders are backfilled where their product ID matches a priced catalog item; unknown product IDs remain unchanged.
- New orders take their unit price from the backend catalog, not client input.
- Payment amounts and confirmed sales derive from the persisted order price and quantity.
- Analytics are reconciled from persisted orders, removing stale aggregate amounts that are not tied to an order.
- Verification: 7 backend tests passed; the Vite production build passed; live endpoints returned the catalog prices, backfilled order/payment amounts, and reconciled analytics (`2` confirmed orders, `₹712.00` sales). The API rejected a new order for an unpriced product.
- The old `₹25.00` aggregate is no longer counted. The legacy `SHOE-API-001` order remains at `₹0.00` because it does not match a catalog product; it was left unchanged as requested.
- Removed the unlinked `CONCURRENT-001` concurrency-test inventory row after verifying no order referenced it.

### Next step

After review and approval, proceed to Phase 7: reliability, testing, and Kafka concepts.

## Phase 7A — Automated business-rule tests

### Scope

Phase 7 is intentionally incremental. This first slice adds automated tests for the core business rules. Retries, dead-letter topics, lag monitoring, outbox consistency, and other reliability concepts are not implemented yet.

### What was built

- Pinned `pytest==9.0.2` dependency.
- Four focused tests under `tests/test_phase7_business_rules.py`.
- Unique temporary PostgreSQL records with cleanup after each test.

### Simple explanation

Tests are executable examples of the business rules. They prove that bad quantities are rejected, duplicate messages do not reserve stock twice, two simultaneous buyers cannot claim one final unit, and failed payment returns stock while cancelling the order.

### Verification

```powershell
& .\.venv\Scripts\python.exe -m pytest tests\test_phase7_business_rules.py -q
```

Result: `4 passed in 1.10s`.

### Acceptance checklist

- [x] Automated tests cover invalid order input.
- [x] Automated tests cover duplicate inventory events.
- [x] Automated tests cover concurrent reservation safety.
- [x] Automated tests cover failed-payment compensation.
- [x] No optional frontend was added.

### Result

Phase 7A is complete. The next reliability concept requires a separate review before implementation.

### Next step

Choose and approve the next Phase 7 slice, such as consumer groups and offsets, retry handling, a dead-letter topic, or the transactional outbox pattern.

## Frontend implementation

### What was built

- Vite + React application under `frontend/`.
- Responsive enterprise layout with sidebar, header, overview carousel, and five routes.
- Live order, inventory, payment, and analytics views backed by FastAPI.
- Order creation, search, status filtering, inventory sorting/filtering, and payment outcome filtering.
- Loading, error, empty, manual refresh, and periodic refresh states.
- Minimal CORS support and read-only order, inventory, and payment endpoints.

### Verification

- Python compilation passed.
- `npm run build` passed.
- Vite returned HTTP 200 for `/overview`.
- Docker Desktop was unavailable during verification, so backend connectivity and database-backed responses could not be exercised locally.

### Known limitation

Payment records are derived from order states because the backend has no separate payment database table. This is explicitly identified in the UI as simulated payment monitoring.
