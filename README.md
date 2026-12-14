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

Phase 2 is complete. See [docs/PROGRESS.md](docs/PROGRESS.md) for the verified environment and phase history.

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
