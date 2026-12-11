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

### Next step

After the acceptance checklist is verified and reviewed, request approval before Phase 2: a Python producer and consumer.
