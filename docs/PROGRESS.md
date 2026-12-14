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

After the acceptance checklist is verified and reviewed, request approval before Phase 2: a Python producer and consumer.
