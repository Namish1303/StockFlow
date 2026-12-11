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

Phase 1 is in progress. See [docs/PROGRESS.md](docs/PROGRESS.md) for the verified environment and phase history.

## Planned technology

- Python
- FastAPI
- Apache Kafka in Docker Desktop using KRaft mode
- PostgreSQL in Docker Desktop
- SQLAlchemy and psycopg
- pytest

Application code and infrastructure will be added incrementally after each phase is reviewed.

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
