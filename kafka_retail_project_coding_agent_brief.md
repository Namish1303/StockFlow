# Real-Time Retail Order & Inventory Management System

## Coding Agent Project Brief

**Project type:** Local-first, event-driven backend application\
**Primary goal:** Learn Apache Kafka by building a practical retail
order and inventory system\
**Budget:** ₹0 --- use only free, open-source software and local
development tools\
**Primary language:** Python\
**Development style:** Simple, incremental, understandable code with
phase-by-phase approval

------------------------------------------------------------------------

## 1. Instructions to the coding agent

You are helping build this project with a learner who wants to
understand what is being developed at every stage.

Follow these rules throughout the project:

1.  **Work in phases. Do not implement the whole project at once.**
2.  At the beginning of each phase, explain:
    -   The business problem this phase addresses.
    -   What we are going to build.
    -   Why each technology or library is needed.
    -   Which files will be created or changed.
    -   How we will verify that the phase works.
3.  Implement only the current phase. Do not start the next phase until
    the user has reviewed the result and explicitly approved continuing.
4.  Keep code simple, readable and beginner-friendly. Prefer
    straightforward functions and small modules over clever
    abstractions, unnecessary design patterns or excessive layers.
5.  Use only libraries that are needed. Explain every new dependency
    before adding it.
6.  Do not add paid services, paid APIs, cloud resources, subscriptions
    or services that require a credit card.
7.  The project must run locally on the user's Windows computer using
    Docker Desktop, Python and VS Code.
8.  Do not assume API keys exist. The core project must work without any
    API keys.
9.  If an optional external API is proposed later, explain why it is
    useful, confirm that a genuinely free option exists, and ask the
    user before adding it. Put any required credentials in a local
    `.env` file and provide an `.env.example` with placeholders. Never
    hard-code secrets or ask the user to paste secrets into chat.
10. Do not silently overwrite user files, delete data, change
    configuration or install additional infrastructure. Explain
    potentially destructive actions and ask first.
11. Do not claim a phase is complete until its commands and acceptance
    checks have actually been run successfully. If execution is
    unavailable, provide the exact commands for the user to run and wait
    for their results.
12. Keep a `README.md` and `docs/PROGRESS.md` up to date. Record
    completed work, commands used, decisions, known issues and the next
    step.
13. At the end of each phase, provide:
    -   What was built.
    -   A simple explanation of how it works.
    -   Files created or changed.
    -   Commands to run.
    -   Expected output.
    -   Acceptance checklist.
    -   Any known limitations.
    -   A request for approval before proceeding.

**Important:** The user wants to learn, not just receive generated code.
Explain the relevant concepts in plain language and avoid dumping large
amounts of code without context.

------------------------------------------------------------------------

## 2. Business problem

Retailers may sell the same products through a website, mobile
application and physical stores. If these channels update stock
independently or with delays, they can show incorrect availability,
accept orders for unavailable products, and require staff to reconcile
stock manually.

This project demonstrates a small event-driven system that coordinates
order processing and stock reservations across independent services.

### Project objective

Build a local retail order processing system that:

-   Accepts orders through a REST API.
-   Publishes order events to Apache Kafka.
-   Checks and reserves stock safely.
-   Simulates payment success or failure.
-   Confirms or rejects orders.
-   Releases reserved stock when payment fails.
-   Records business events for simple analytics.
-   Demonstrates how services recover from failures and duplicate
    messages.

This is a learning project and a local simulation. It is not a
production-ready commerce or payment platform.

------------------------------------------------------------------------

## 3. How the system should work

Example: a customer orders two units of a product.

1.  The Order API validates the request and creates an order with a
    `PENDING` status.
2.  The Order API publishes an `OrderCreated` event to Kafka.
3.  The Inventory service consumes the event.
4.  The Inventory service checks stock and reserves the requested
    quantity using a database transaction.
5.  It publishes either `StockReserved` or `StockRejected`.
6.  The Payment service consumes `StockReserved` and simulates a payment
    result.
7.  On payment success, it publishes `PaymentSucceeded`.
8.  On payment failure, it publishes `PaymentFailed`.
9.  The Order service updates the order status.
10. If payment fails, the inventory service consumes the failure event
    and releases the reservation.
11. An Analytics consumer reads relevant events and maintains simple
    sales/order metrics.

Use asynchronous communication through Kafka between services. Do not
make services directly call one another for their normal
event-processing workflow.

### Important inventory correctness rule

PostgreSQL is the source of truth for inventory quantities. Kafka
transports events; it does not itself prevent overselling.

Stock reservation must be atomic. Use a database transaction and a safe
conditional update (for example, update stock only when available
quantity is sufficient). Two concurrent orders must not reserve the same
final units.

### Important order lifecycle

Use a small, explicit set of statuses:

-   `PENDING`
-   `STOCK_RESERVED`
-   `PAYMENT_PENDING`
-   `CONFIRMED`
-   `REJECTED`
-   `CANCELLED`

Keep transitions understandable and validate them. Do not add complex
workflow machinery until the basic lifecycle works.

------------------------------------------------------------------------

## 4. Technology choices and cost rules

Use these technologies unless a clear technical reason requires a
change:

  -----------------------------------------------------------------------
  Technology              Purpose                 Cost approach
  ----------------------- ----------------------- -----------------------
  Python                  Application code        Free

  Apache Kafka            Event streaming         Run locally in Docker

  Docker Desktop /        Local infrastructure    Use under applicable
  Compose                                         free-use terms

  PostgreSQL              Persistent storage      Run locally in Docker

  FastAPI                 REST API                Open source

  Pydantic                Request and event       Included with FastAPI
                          validation              ecosystem

  SQLAlchemy              Database access         Open source

  psycopg                 PostgreSQL driver       Open source

  confluent-kafka         Python Kafka client     Open source client
                                                  library

  pytest                  Automated tests         Open source

  Streamlit               Optional local          Open source
                          dashboard               
  -----------------------------------------------------------------------

Use compatible, stable versions and pin dependencies in
`requirements.txt` after verifying them. Avoid adding packages "just in
case."

### Cost and external service policy

-   No paid cloud hosting.
-   No managed Kafka service.
-   No paid database service.
-   No paid monitoring or logging service.
-   No paid payment gateway.
-   No AI APIs or other metered APIs.
-   No cloud deployment required.
-   No API keys required for the core project.

Payment must be simulated locally. Notifications can initially be
printed to the console or stored as records. Do not integrate email, SMS
or real payment providers unless the user later requests it and approves
a free option.

The project should remain useful even if the user never creates an
external account.

------------------------------------------------------------------------

## 5. Proposed repository structure

Create the structure gradually. Do not create every file in the first
phase.

``` text
kafka-retail-system/
├── app/
│   ├── common/
│   │   ├── config.py
│   │   ├── events.py
│   │   └── kafka_utils.py
│   ├── order_service/
│   │   ├── main.py
│   │   ├── producer.py
│   │   └── ...
│   ├── inventory_service/
│   │   ├── consumer.py
│   │   └── ...
│   ├── payment_service/
│   │   ├── consumer.py
│   │   └── ...
│   └── analytics_service/
│       └── consumer.py
├── tests/
├── docs/
│   ├── ARCHITECTURE.md
│   └── PROGRESS.md
├── .env.example
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

Keep the structure smaller if that makes the early phases easier.
Introduce folders only when they provide a clear benefit.

------------------------------------------------------------------------

## 6. Development phases and approval gates

### Phase 0 --- Project definition and local environment

**Purpose:** Confirm the project can be developed locally without paid
services.

Tasks: - Inspect the existing project directory before creating or
changing files. - Confirm Python, Docker Desktop and Docker Compose are
available. - Create the project folder and Git repository if the user
approves. - Create a Python virtual environment. - Create `.gitignore`
so virtual environments, `.env`, caches and local data are not
committed. - Create a minimal `README.md` and `docs/PROGRESS.md`. - Do
not start Kafka or add application code until the environment is
confirmed.

Acceptance criteria: - Python version is visible. - Docker version and
Compose version are visible. - Virtual environment activates
successfully. - Git repository is initialized if selected. - No paid
account or API key is needed.

**Stop and ask the user to confirm before Phase 1.**

### Phase 1 --- Run Kafka locally and learn the basics

**Purpose:** Understand Kafka before building business services.

Tasks: - Add a simple local Kafka service to Docker Compose using Apache
Kafka's official image and its supported KRaft configuration. - Do not
add ZooKeeper. - Configure a local listener that Python code running on
Windows can reach. - Start Kafka and verify broker health using Kafka's
command-line tools. - Create a topic named `orders`. - Explain broker,
topic, partition, producer, consumer and offset in plain language. -
Send and read a simple test message using Kafka command-line tools.

Acceptance criteria: - Kafka container starts and remains healthy. -
Topic `orders` can be created and described. - A test message can be
produced and consumed. - User understands the basic
producer/topic/consumer flow.

Do not build FastAPI or PostgreSQL integration in this phase.

**Stop and ask for approval before Phase 2.**

### Phase 2 --- Python producer and consumer

**Purpose:** Send and receive Kafka events from Python.

Tasks: - Add the minimum required Python Kafka client dependency. -
Create a small producer script that sends a JSON order event to
`orders`. - Create a small consumer script that reads and prints the
event. - Explain JSON, serialization, Kafka bootstrap server and
consumer group. - Handle basic connection errors and clean shutdown. -
Keep the scripts short and easy to understand.

Example event:

``` json
{
  "event_id": "unique-event-id",
  "event_type": "OrderCreated",
  "order_id": "ORD-1001",
  "product_id": "SHOE-001",
  "quantity": 2
}
```

Acceptance criteria: - Run the consumer in one terminal. - Run the
producer in another terminal. - Consumer displays the event sent by the
producer. - Restarting the consumer and understanding offsets is
demonstrated.

**Stop and ask for approval before Phase 3.**

### Phase 3 --- Database and Order API

**Purpose:** Accept real API requests and persist orders.

Tasks: - Add PostgreSQL to Docker Compose. - Create a simple database
connection using SQLAlchemy and psycopg. - Create an `orders` table. -
Build a small FastAPI application. - Implement `POST /orders` and
`GET /orders/{order_id}`. - Validate incoming order data using
Pydantic. - Save a new order with status `PENDING`. - Publish
`OrderCreated` to Kafka after the database transaction succeeds. -
Explain the possibility of a database-write/Kafka-publish failure.
Initially document this limitation; introduce an outbox pattern only in
a later reliability phase.

Acceptance criteria: - API starts locally. - A request creates an order
in PostgreSQL. - The corresponding event is visible in Kafka. - The
order can be retrieved through the API.

**Stop and ask for approval before Phase 4.**

### Phase 4 --- Inventory service and stock reservation

**Purpose:** Prevent orders from reserving more stock than is available.

Tasks: - Create a `products` or `inventory` table with product ID, name
and available quantity. - Add a few sample products using a simple seed
script. - Build an inventory consumer for `OrderCreated`. - Reserve
stock in a database transaction using a conditional update. - Publish
`StockReserved` or `StockRejected`. - Make processing safe against
duplicate `OrderCreated` events using an event-processing/idempotency
record. - Explain transaction safety and duplicate delivery.

Acceptance criteria: - An order for available stock reserves the
requested quantity. - An order for unavailable stock is rejected. - Two
concurrent orders cannot reserve more than the available quantity. -
Replaying the same event does not reserve stock twice.

**Stop and ask for approval before Phase 5.**

### Phase 5 --- Payment simulation and order lifecycle

**Purpose:** Complete or cancel orders based on payment outcomes.

Tasks: - Build a local payment consumer that reads `StockReserved`. -
Simulate payment success/failure deterministically for tests (for
example, based on a request field or test configuration). - Publish
`PaymentSucceeded` or `PaymentFailed`. - Update order status based on
resulting events. - On payment failure, publish or route a stock-release
event and restore reserved inventory safely. - Make event handling
idempotent. - Add a simple endpoint to retrieve order status.

Acceptance criteria: - Successful payment leads to `CONFIRMED`. - Failed
payment leads to `CANCELLED` or another clearly documented terminal
state. - Failed payment releases reserved stock exactly once. - Repeated
events do not duplicate payment or stock effects.

**Stop and ask for approval before Phase 6.**

### Phase 6 --- Analytics and local dashboard

**Purpose:** Show the business value of event streaming.

Tasks: - Add an independent analytics consumer. - Consume order and
payment events. - Maintain simple aggregate metrics, such as total
orders, confirmed orders, rejected orders and sales total. - Expose
metrics through a simple API or read them from PostgreSQL. - Build a
small local Streamlit dashboard only after the data flow works. -
Explain that this is a basic near-real-time view, not a full enterprise
BI platform.

Acceptance criteria: - New events update analytics. - Dashboard shows
the core metrics. - Dashboard runs locally without an external account.

**Stop and ask for approval before Phase 7.**

### Phase 7 --- Reliability, testing and Kafka concepts

**Purpose:** Learn what makes event-driven systems reliable.

Introduce one concept at a time and demonstrate it with a test:

-   Consumer groups and how work is distributed.
-   Topics and partitions.
-   Message keys and ordering within a partition.
-   Offset commits and at-least-once processing.
-   Duplicate messages and idempotent consumers.
-   Retry topics or a simple retry strategy.
-   Dead Letter Topic (DLT) for messages that cannot be processed.
-   Consumer lag and basic Kafka monitoring.
-   Service restart and recovery tests.
-   Concurrent order tests.
-   Database/Kafka consistency and the transactional outbox pattern.
-   Saga-style compensation for multi-step order processing.

Do not implement all advanced patterns at once. Explain the problem each
pattern solves before adding it.

Acceptance criteria: - Automated tests cover important business rules. -
Failure and recovery scenarios are documented and demonstrated. -
Duplicate events do not corrupt inventory or order state. - README
explains how to run the system and its limitations.

**Stop and ask for approval before any optional extension.**

### Optional extensions --- only after the core project works

Possible extensions, subject to user approval: - Kafka Connect for
moving data between Kafka and a database. - Schema Registry and Avro or
Protobuf. - More detailed metrics and dashboards. - Additional sales
channels such as store and mobile orders. - A local load-test script. -
A local notification interface.

Do not add these to the initial implementation.

------------------------------------------------------------------------

## 7. Event design guidelines

Use JSON initially because it is easy to inspect and understand. Keep
event names and payloads consistent.

Suggested event types:

  Event                Published when
  -------------------- ------------------------------------------------
  `OrderCreated`       API accepts and saves a new order
  `StockReserved`      Inventory successfully reserves stock
  `StockRejected`      Inventory cannot fulfil the requested quantity
  `PaymentSucceeded`   Simulated payment succeeds
  `PaymentFailed`      Simulated payment fails
  `StockReleased`      Previously reserved stock is returned
  `OrderConfirmed`     Order is fully confirmed
  `OrderCancelled`     Order is cancelled

Every event should include: - `event_id` --- unique identifier. -
`event_type` --- event name. - `occurred_at` --- timestamp in ISO 8601
format. - `order_id` --- related order identifier where applicable. -
`payload` --- event-specific data.

Do not introduce a schema registry in the first phases. Validate event
payloads with simple Pydantic models when appropriate.

------------------------------------------------------------------------

## 8. Security and configuration

-   Keep local configuration in `.env`.
-   Commit `.env.example`, never `.env`.
-   Add `.env` to `.gitignore`.
-   Use harmless local development credentials for the local database
    only.
-   Do not expose Kafka or PostgreSQL ports publicly.
-   Do not commit passwords, tokens, API keys or personal data.
-   If an optional API key is ever needed, explain its purpose and
    free-tier limitations first. The user will enter it locally.
-   Never ask the user to reveal the key in chat.

The core project should require no external credentials.

------------------------------------------------------------------------

## 9. Code quality and simplicity rules

-   Use clear names and type hints where they improve readability.
-   Keep functions small and focused.
-   Prefer straightforward synchronous code for the initial learning
    stages unless asynchronous code is necessary.
-   Avoid microservices frameworks, dependency injection frameworks,
    elaborate abstractions and unnecessary packages.
-   Use environment variables for configuration.
-   Add logging that helps the learner understand what each service is
    doing.
-   Handle errors explicitly; do not silently swallow exceptions.
-   Add tests for business logic before adding complicated
    infrastructure tests.
-   Explain important Kafka settings rather than copying unexplained
    configuration.
-   Keep each phase small enough to review.

------------------------------------------------------------------------

## 10. How the coding agent should begin

When this brief is first provided:

1.  Summarize the business problem and the proposed solution in a few
    sentences.
2.  Confirm the project is local-first and has a ₹0 budget.
3.  Inspect the existing working directory and preserve any existing
    work.
4.  Ask for the project directory if it is not clear.
5.  Begin **Phase 0 only**.
6.  Explain each action before making changes.
7.  Show the files created and the exact verification commands.
8.  Stop and wait for the user's confirmation.

**Do not jump ahead to Kafka setup, API development or the later phases
until the user approves the previous phase.**

------------------------------------------------------------------------

## 11. Definition of success

The project is successful when a user can create a retail order through
the API and observe the event-driven workflow:

-   Order is saved.
-   Kafka distributes the event.
-   Inventory is reserved safely or the order is rejected.
-   Payment is simulated.
-   Order is confirmed or cancelled.
-   Failed payment releases stock.
-   Analytics reflect the events.
-   Services can restart and recover without corrupting business data.

The learner should also be able to explain the role of Kafka, producers,
consumers, topics, partitions, consumer groups, offsets, retries and
idempotency, and explain why the system uses asynchronous event-driven
communication.
