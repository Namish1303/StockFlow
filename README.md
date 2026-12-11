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

Phase 0 is in progress. See [docs/PROGRESS.md](docs/PROGRESS.md) for the verified environment and the next approval gate.

## Planned technology

- Python
- FastAPI
- Apache Kafka in Docker Desktop using KRaft mode
- PostgreSQL in Docker Desktop
- SQLAlchemy and psycopg
- pytest

Application code and infrastructure will be added incrementally after each phase is reviewed.

## Local setup

From PowerShell in this directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python --version
```

Later phases will add their own dependencies and verification commands. Do not start Kafka or PostgreSQL yet.
