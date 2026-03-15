# IVP Command Processing Service

An event-driven **CQRS command processing service** for managing the full lifecycle of investment plans:
creation, execution, and tracking order results from an external Order Domain.

Built as part of a distributed, event-sourced architecture where all inter-service communication
happens exclusively through **Apache Kafka**.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Kafka Topics & Message Flows](#kafka-topics--message-flows)
- [Domain Model](#domain-model)
- [Idempotency Approach](#idempotency-approach)
- [Error Handling](#error-handling)
- [Contract Extensions](#contract-extensions)
- [Build, Run & Test](#build-run--test)
- [Design Decision Records](#design-decision-records)
- [Sequence Diagrams](#sequence-diagrams)
- [What I Would Change With More Time](#what-i-would-change-with-more-time)

---

## Architecture Overview

```
┌────────────────┐                          ┌───────────────────────┐
│   API Service  │──── CreatePlan ────────→ │                       │
└────────────────┘    (ivp-commands)         │                       │
                                            │   IVP Command Service │
┌────────────────┐                          │                       │
│   Scheduler    │──── ExecutePlan ────────→ │   ┌───────────────┐  │
└────────────────┘    (ivp-commands)         │   │ Command       │  │
                                            │   │ Handlers      │  │
┌────────────────┐                          │   ├───────────────┤  │
│   Read Model   │←── IVP Events ────────── │   │ Domain Model  │  │
│   (not scope)  │    (ivp-events)          │   ├───────────────┤  │
└────────────────┘                          │   │ PostgreSQL    │  │
                                            │   └───────────────┘  │
┌────────────────┐                          │                       │
│ Order Domain   │←── CreateOrder ────────── │                       │
│ (not scope)    │    (order-commands)       │                       │
│                │                          │                       │
│                │──── OrderExecuted ──────→ │                       │
│                │──── OrderFailed ────────→ │                       │
└────────────────┘    (order-events)         └───────────────────────┘
```

**This service is responsible for:**

1. **Consuming `CreatePlan` commands** from the API Service → validating, persisting, emitting `PlanCreated`
2. **Consuming `ExecutePlan` commands** from the Scheduler → creating an execution with orders, emitting `CreateOrder` commands
3. **Consuming `OrderExecuted` / `OrderFailed` events** from the Order Domain → updating order status, emitting `PlanOrderFilled` / `PlanOrderRejected`, and when all orders resolve → emitting `PlanExecutionCompleted`

### Example Flow

```
1. ← CreatePlan: "Monthly Tech", AAPL €100 + GOOGL €50       (from ivp-commands)
   → PlanCreated: planId=X                                    (to ivp-events)

2. ← ExecutePlan: planId=X, date=2026-03-01                   (from ivp-commands)
   → CreateOrder: AAPL, €100, BUY                             (to order-commands)
   → CreateOrder: GOOGL, €50, BUY                             (to order-commands)

3. ← OrderExecuted: orderId=A                                 (from order-events)
   → PlanOrderFilled: AAPL                                    (to ivp-events)

4. ← OrderFailed: orderId=B, "insufficient liquidity"         (from order-events)
   → PlanOrderRejected: GOOGL                                 (to ivp-events)
   → PlanExecutionCompleted: PARTIALLY_FILLED                  (to ivp-events)
```

→ See [Full End-to-End Sequence Diagram](docs/diagrams/sequence-full-flow.md) for the detailed version with all participants, DB interactions, and state transitions.

---

## Tech Stack

| Component        | Technology                       | Rationale                                                    |
|------------------|----------------------------------|--------------------------------------------------------------|
| Language         | Java 21                          | Records (DTOs), sealed classes (message hierarchies), pattern matching switch (routing/errors), virtual threads (Kafka listeners) |
| Framework        | Spring Boot 4.0.3                | Virtual thread auto-config, `@ServiceConnection` for Testcontainers, rich Kafka & JPA integration |
| Messaging        | Apache Kafka (spring-kafka)      | Event-driven backbone, at-least-once delivery                |
| Persistence      | PostgreSQL + Spring Data JPA     | ACID transactions, unique constraints for idempotency        |
| Serialization    | Jackson JSON + `jackson-datatype-jsr310` | Human-readable, `LocalDate`/`Instant` support (explicit dep since no web starter) |
| Build            | Maven                            | As specified in requirements                                 |
| Testing          | JUnit 5 + Testcontainers         | Real Kafka + PostgreSQL in integration tests                 |
| Code Generation  | Lombok (JPA entities only)       | `@Getter`, `@NoArgsConstructor` for entities — records used everywhere else |

### Java 21 Features Used

| Feature | JEP | Where Applied |
|---------|-----|---------------|
| **Records** | 395 | All command/event DTOs (10 types) — immutable, compact, no Lombok needed |
| **Sealed interfaces** | 409 | `IvpCommand`, `OrderEvent`, `IvpEvent` — exhaustive `switch`, closed type hierarchies |
| **Pattern matching `switch`** | 441 | Consumer routing (`dispatch()`), error handling (`handleError()`) — compiler-verified exhaustiveness |
| **Virtual threads** | 444 | `spring.threads.virtual.enabled=true` — Kafka listener threads yield during blocking DB/Kafka I/O |

### Why NOT Records for JPA Entities?

JPA entities (`InvestmentPlan`, `PlanExecution`, `PlanOrder`) require mutable state (status transitions), no-arg constructors (JPA proxies), and non-final fields (Hibernate reflection). Records are immutable by design, making them incompatible. Lombok is used only for these 3 entities + 1 embeddable.

---

## Project Structure

```
src/main/java/com/fintech/ivpcommandservice/
├── IvpCommandServiceApplication.java          # Spring Boot entry point
├── config/
│   └── KafkaTopicConfig.java                  # Topic declarations (auto-create in dev/test)
├── domain/
│   ├── model/
│   │   ├── InvestmentPlan.java                # Aggregate root — plan definition
│   │   ├── PlanExecution.java                 # Execution aggregate — tracks one execution run
│   │   ├── PlanOrder.java                     # Entity — individual order within an execution
│   │   ├── PlanInvestment.java                # Value object — instrument + amount pair
│   │   ├── PlanStatus.java                    # Enum: ACTIVE
│   │   ├── ExecutionStatus.java               # Enum: PENDING, COMPLETED
│   │   ├── OrderStatus.java                   # Enum: PENDING, FILLED, REJECTED
│   │   └── ExecutionResult.java               # Enum: FULLY_FILLED, PARTIALLY_FILLED, FULLY_REJECTED
│   └── repository/
│       ├── InvestmentPlanRepository.java       # JPA repository for plans
│       └── PlanExecutionRepository.java        # JPA repository for executions (with order query)
├── command/
│   ├── inbound/
│   │   ├── IvpCommand.java                    # Sealed interface: permits CreatePlanCommand, ExecutePlanCommand
│   │   ├── CreatePlanCommand.java             # Record: userId, name, investments[], executionDay
│   │   ├── ExecutePlanCommand.java            # Record: planId, executionDate
│   │   └── PlanInvestmentDto.java             # Record: instrument, amount
│   └── outbound/
│       ├── CreateOrderCommand.java            # Record: orderId, userId, instrument, amount, direction, planId, executionId
│       └── OrderDirection.java                # Enum: BUY, SELL
├── event/
│   ├── inbound/
│   │   ├── OrderEvent.java                    # Sealed interface: permits OrderExecutedEvent, OrderFailedEvent
│   │   ├── OrderExecutedEvent.java            # Record: orderId, planId, executionId
│   │   └── OrderFailedEvent.java              # Record: orderId, reason, planId, executionId
│   └── outbound/
│       ├── IvpEvent.java                      # Sealed interface: permits all outbound events
│       ├── PlanCreatedEvent.java              # Record: full plan snapshot on creation
│       ├── PlanOrderFilledEvent.java          # Record: individual order filled notification
│       ├── PlanOrderRejectedEvent.java        # Record: individual order rejected notification
│       └── PlanExecutionCompletedEvent.java   # Record: execution summary with result enum
├── handler/
│   ├── CreatePlanCommandHandler.java          # Business logic: validate → persist → emit PlanCreated
│   ├── ExecutePlanCommandHandler.java         # Business logic: lookup plan → create execution → emit CreateOrders
│   └── OrderEventHandler.java                # Business logic: update order → check completion → emit events
├── kafka/
│   ├── consumer/
│   │   ├── IvpCommandConsumer.java            # Listens on ivp-commands, sealed dispatch + pattern matching switch
│   │   └── OrderEventConsumer.java            # Listens on order-events, sealed dispatch + pattern matching switch
│   └── producer/
│       ├── OrderCommandProducer.java          # Publishes to order-commands
│       └── IvpEventProducer.java              # Publishes to ivp-events
└── exception/
    ├── PlanNotFoundException.java             # Unknown planId in ExecutePlan
    ├── DuplicateExecutionException.java       # Same planId + executionDate
    └── InvalidCommandException.java           # Validation failures
```

---

## Kafka Topics & Message Flows

| Topic              | Direction | Key          | Messages                                     |
|--------------------|-----------|--------------|----------------------------------------------|
| `ivp-commands`     | Inbound   | `userId` / `planId` | `CreatePlan`, `ExecutePlan`             |
| `ivp-events`       | Outbound  | `planId`     | `PlanCreated`, `PlanOrderFilled`, `PlanOrderRejected`, `PlanExecutionCompleted` |
| `order-commands`   | Outbound  | `orderId`    | `CreateOrder`                                |
| `order-events`     | Inbound   | `orderId`    | `OrderExecuted`, `OrderFailed`               |

**Message routing** uses a two-step approach: first, a `commandType` / `eventType` Kafka header
selects the deserialization target (with payload-inference fallback). Then, the deserialized object
is dispatched via Java 21 **pattern matching `switch`** on **sealed interfaces** — the compiler
ensures all message types are handled exhaustively.

**Consumer group**: `ivp-command-service-group` — single logical consumer for all inbound topics.

**Ack mode**: `RECORD` — each message is acknowledged individually after successful processing.

**Virtual threads**: `spring.threads.virtual.enabled=true` — Kafka listener threads are virtual
(Java 21 / Spring Boot 4), so blocking DB queries and Kafka publishes in handlers yield the carrier
thread instead of pinning it.

---

## Domain Model

### Entity Relationship

```
┌─────────────────────┐
│   InvestmentPlan    │
│─────────────────────│
│ planId (PK, UUID)   │        ┌──────────────────────┐
│ userId              │        │   PlanExecution       │
│ name                │        │──────────────────────│
│ executionDay        │  1──N  │ executionId (PK,UUID) │       ┌─────────────────┐
│ status (ACTIVE)     │◄──────│ planId (FK)           │       │   PlanOrder     │
│ createdAt           │        │ executionDate         │  1──N │─────────────────│
│ version (@Version)  │        │ status (PENDING/      │◄─────│ orderId (PK,UUID)│
│                     │        │         COMPLETED)    │       │ executionId (FK) │
│ investments[]       │        │ result (FULLY_FILLED/ │       │ instrument       │
│  ├─ instrument      │        │   PARTIALLY_FILLED/   │       │ amount           │
│  └─ amount          │        │   FULLY_REJECTED)     │       │ status (PENDING/ │
└─────────────────────┘        └──────────────────────┘       │   FILLED/REJECTED)│
                                                               │ failureReason    │
                                                               └─────────────────┘
```

### State Machines

**PlanOrder:**
```
[PENDING] ──OrderExecuted──→ [FILLED]
[PENDING] ──OrderFailed────→ [REJECTED]
```

**PlanExecution:**
```
[PENDING] ──all orders resolved──→ [COMPLETED]
                                     ├─ FULLY_FILLED     (all FILLED)
                                     ├─ PARTIALLY_FILLED (mix of FILLED + REJECTED)
                                     └─ FULLY_REJECTED   (all REJECTED)
```

### Key Constraints

| Constraint                              | Level       | Purpose                                  |
|-----------------------------------------|-------------|------------------------------------------|
| `UNIQUE(planId, executionDate)`         | Database    | Prevent duplicate executions per date    |
| `@Version` on InvestmentPlan            | JPA         | Optimistic locking for concurrent access |
| `OrderStatus.PENDING` guard             | Application | Idempotent order result processing       |
| `ExecutionStatus.PENDING` guard         | Application | Prevent duplicate completion events      |

---

## Idempotency Approach

Every inbound message is handled idempotently. The strategy combines **database-level constraints**
with **application-level guards**:

| Message            | Strategy                                                                                    |
|--------------------|---------------------------------------------------------------------------------------------|
| `CreatePlan`       | Optional `idempotencyKey` → deterministic UUID via `UUID.nameUUIDFromBytes()`. If plan exists by that ID, skip. |
| `ExecutePlan`      | Unique constraint on `(planId, executionDate)`. If execution exists, log and skip.          |
| `OrderExecuted`    | Check `PlanOrder.status == PENDING` before transitioning to `FILLED`. Already-resolved orders are no-ops. |
| `OrderFailed`      | Check `PlanOrder.status == PENDING` before transitioning to `REJECTED`. Same guard as above. |
| Completion check   | `PlanExecution.status == COMPLETED` guard prevents emitting `PlanExecutionCompleted` twice. |

**Why dual-layer?** Database constraints catch race conditions (concurrent Kafka consumers processing
the same partition rebalance). Application guards provide fast-path skipping without hitting the DB
for constraint violations.

→ See [ADR-002: Idempotency Strategy](docs/architecture/ADR-002-idempotency-strategy.md)

---

## Error Handling

| Error Category           | Behavior                                                              |
|--------------------------|-----------------------------------------------------------------------|
| **Validation failure**   | `InvalidCommandException` thrown, message logged and skipped          |
| **Unknown planId**       | `PlanNotFoundException` thrown on `ExecutePlan`, logged and skipped    |
| **Unknown orderId**      | Order event logged as warning, skipped (Order Domain may be ahead)    |
| **Deserialization error** | Caught in consumer, logged with full payload for debugging           |
| **Kafka publish failure** | Spring Kafka retry (3 attempts), then logged as error               |
| **DB constraint violation** | Treated as idempotent duplicate, logged at INFO level              |

**Dead Letter Topic (future):** Unprocessable messages should route to `ivp-commands.DLT` /
`order-events.DLT` for manual investigation. Not implemented in v1 but recommended for production.

→ See [ADR-005: Error Handling Strategy](docs/architecture/ADR-005-error-handling-strategy.md)

---

## Contract Extensions

The Order Domain's current contracts (`CreateOrder`, `OrderExecuted`, `OrderFailed`) lack fields
needed for **cross-domain correlation**. We extend them:

| Contract          | Added Fields                 | Purpose                                           |
|-------------------|------------------------------|---------------------------------------------------|
| `CreateOrder`     | `orderId`, `planId`, `executionId` | Deterministic order ID + correlation back to plan |
| `OrderExecuted`   | `planId`, `executionId`      | Efficient execution lookup without scanning       |
| `OrderFailed`     | `planId`, `executionId`      | Same as above                                     |

**`orderId` ownership decision:** The IVP service generates `orderId` (UUID) when creating orders,
rather than letting the Order Domain assign it. This is required because we need to correlate
`OrderExecuted`/`OrderFailed` events back to specific `PlanOrder` records. If the Order Domain
generates the `orderId`, we'd need a response event to learn the assigned ID — adding latency and
complexity. By including `orderId` in the `CreateOrder` command, the Order Domain simply uses our ID
as a correlation key. This is a common pattern in event-driven systems where the **caller generates
the ID** for immediate correlation.

**Approach to requesting changes:** Propose these as **optional fields** in the Order Domain schema.
The Order Domain should pass-through `planId` and `executionId` from the `CreateOrder` command into
its result events. This is a common "correlation ID" pattern and doesn't affect the Order Domain's
internal logic.

**Fallback if rejected:** Maintain a local `orderId → (planId, executionId)` mapping table. Query
it when receiving order events. This adds latency and storage but preserves autonomy.

→ See [ADR-006: Cross-Domain Contract Extensions](docs/architecture/ADR-006-cross-domain-contract-extensions.md)

---

## Build, Run & Test

### Prerequisites

- **Java 21+**
- **Docker** (required for Testcontainers — PostgreSQL and Kafka containers)
- **Maven 3.9+** (or use the included `./mvnw` wrapper)

### Build

```bash
./mvnw clean package
```

### Run Tests

```bash
./mvnw verify
```

Tests use **Testcontainers** to spin up real PostgreSQL and Kafka instances. No mocks for
infrastructure — all integration tests exercise the full stack.

### Run Locally

A `docker-compose.yml` is provided with PostgreSQL, Kafka (KRaft mode), Kafka UI, and the application itself.

#### Option A: Run Everything in Docker (Recommended)

```bash
# Build the application image and start all services
docker compose up --build -d

# Follow application logs
docker compose logs -f ivp-command-service

# Stop everything
docker compose down

# Stop and remove data volumes (fresh start)
docker compose down -v
```

#### Option B: Run App Outside Docker (Local Dev)

```bash
# Start infrastructure only (PostgreSQL + Kafka + Kafka UI)
docker compose up -d postgres kafka kafka-ui

# Wait for Kafka to be healthy
docker compose ps   # kafka should show "healthy"

# Run the application locally (connects to localhost:5432 and localhost:9092)
./mvnw spring-boot:run

# Stop infrastructure when done
docker compose down
```

#### Services

| Service | URL / Port | Purpose |
|---------|-----------|---------|
| IVP Command Service | Container-only (no REST — pure Kafka) | Command processing |
| PostgreSQL | `localhost:5432` | Persistence |
| Kafka | `localhost:9092` | Event streaming |
| **Kafka UI** | [http://localhost:8090](http://localhost:8090) | Browse topics, publish messages, monitor consumer groups |

#### Live Demo with Kafka UI

Open [http://localhost:8090](http://localhost:8090) to interact with the running service:

1. **Publish commands** — Go to Topics → `ivp-commands` → Produce Message to send `CreatePlan` / `ExecutePlan` commands
2. **Watch events** — Browse Topics → `ivp-events` to see `PlanCreated`, `PlanOrderFilled`, `PlanOrderRejected`, `PlanExecutionCompleted` events appear
3. **Simulate Order Domain** — Publish `OrderExecuted` / `OrderFailed` events on `order-events` to trigger order result processing
4. **Monitor consumer groups** — Check `ivp-command-service-group` for partition assignments and lag

→ See [DEMO_GUIDE.md](docs/DEMO_GUIDE.md) for step-by-step walkthrough with sample JSON payloads for each scenario.

The app runs as a **non-web process** (`spring.main.web-application-type=none`) — no embedded Tomcat.
It stays alive via `@KafkaListener` threads consuming from `ivp-commands` and `order-events`.

### Test Coverage

| Test Category                    | What's Tested                                               |
|----------------------------------|-------------------------------------------------------------|
| Plan creation (happy path)       | Valid command → plan persisted → PlanCreated emitted         |
| Plan creation (validation)       | Empty investments, invalid day, blank name → rejected       |
| Plan creation (idempotency)      | Same idempotencyKey twice → single plan created             |
| Plan execution (happy path)      | Valid plan + date → execution + orders created → CreateOrders emitted |
| Plan execution (idempotency)     | Same planId + date twice → single execution                 |
| Plan execution (unknown plan)    | Unknown planId → PlanNotFoundException                      |
| Repository queries               | `findByOrderId` JPQL, unique constraint, `existsByPlanIdAndExecutionDate` |
| Order filled                     | OrderExecuted → PlanOrderFilled emitted                     |
| Order rejected                   | OrderFailed → PlanOrderRejected emitted                     |
| Partial fill                     | 1 filled + 1 rejected → PARTIALLY_FILLED                   |
| Full fill                        | All filled → FULLY_FILLED                                   |
| Full rejection                   | All rejected → FULLY_REJECTED                               |
| Duplicate order event            | Same OrderExecuted twice → single state transition          |
| Full E2E flow                    | Kafka in → processing → Kafka out, all topics verified      |

---

## Design Decision Records

| ADR | Title | Summary |
|-----|-------|---------|
| [ADR-001](docs/architecture/ADR-001-persistence-strategy.md) | Persistence Strategy | PostgreSQL + JPA for ACID, constraints, and Testcontainers |
| [ADR-002](docs/architecture/ADR-002-idempotency-strategy.md) | Idempotency Strategy | Dual-layer: DB constraints + application guards |
| [ADR-003](docs/architecture/ADR-003-kafka-topic-design.md) | Kafka Topic Design | 4 topics, JSON serialization, type headers, partition keys |
| [ADR-004](docs/architecture/ADR-004-domain-model-design.md) | Domain Model Design | Rich entities with behavior, state machines, aggregate boundaries |
| [ADR-005](docs/architecture/ADR-005-error-handling-strategy.md) | Error Handling Strategy | Fail-fast for validation, skip for unknowns, DLT for poison pills |
| [ADR-006](docs/architecture/ADR-006-cross-domain-contract-extensions.md) | Cross-Domain Contract Extensions | Adding correlation IDs to Order Domain contracts |
| [ADR-007](docs/architecture/ADR-007-event-schema-design.md) | Event Schema Design | Full schemas for all outbound IVP events |

---

## Sequence Diagrams

| Diagram | Description |
|---------|-------------|
| [Create Plan Flow](docs/diagrams/sequence-create-plan.md) | Happy path, validation failure, idempotent duplicate |
| [Execute Plan Flow](docs/diagrams/sequence-execute-plan.md) | Happy path, unknown plan, duplicate date |
| [Order Executed Flow](docs/diagrams/sequence-order-executed.md) | Happy path, duplicate event, completion check |
| [Order Failed Flow](docs/diagrams/sequence-order-failed.md) | Happy path, duplicate event, completion check |
| [Full End-to-End Flow](docs/diagrams/sequence-full-flow.md) | Complete lifecycle from CreatePlan to PlanExecutionCompleted |
| [Fully Filled Scenario](docs/diagrams/sequence-fully-filled.md) | All orders succeed → FULLY_FILLED |
| [Partial Fill Scenario](docs/diagrams/sequence-partial-fill.md) | Mixed results: one filled, one rejected |
| [Fully Rejected Scenario](docs/diagrams/sequence-fully-rejected.md) | All orders fail |
| [State Machines](docs/diagrams/state-machine.md) | State transitions for PlanOrder, PlanExecution, InvestmentPlan |
| [Component Architecture](docs/diagrams/component-diagram.md) | System-level component and data flow diagram |

---

## What I Would Change With More Time

1. **Transactional Outbox Pattern** — Currently, Kafka publishes happen after the DB transaction
   commits (not inside it). This prevents the dual-write issue where idempotency checks skip a
   retry after a committed-but-unpublished state. However, a crash between commit and publish still
   loses events. An outbox table with CDC (Debezium) or a polling publisher would guarantee
   exactly-once delivery by making the event persistence part of the same DB transaction.

2. **Schema Registry** — Move from JSON with type headers to Avro/Protobuf with Confluent Schema
   Registry for contract evolution, backward/forward compatibility checks at deploy time.

3. **Dead Letter Topics** — Route unprocessable messages to `*.DLT` topics with full context
   (original payload, error, timestamp) for operational investigation.

4. **Observability** — Micrometer metrics (command processing latency, order fill rates),
   distributed tracing (OpenTelemetry correlation IDs through Kafka headers), structured logging.

5. **Saga / Process Manager** — For complex multi-step flows, introduce an explicit saga that
   tracks execution progress and handles timeouts (e.g., orders stuck in PENDING for >24h).

6. **Plan Lifecycle Management** — Support deactivating/updating plans, preventing execution of
   inactive plans, versioning plan changes.

7. **Flyway Migrations** — Replace `ddl-auto=update` with explicit, versioned SQL migrations for
   production safety.

8. **Kafka Consumer Concurrency** — Tune partition count and `concurrency` on `@KafkaListener`
   for throughput. Currently single-threaded per topic.

9. **Retry with Exponential Backoff** — For transient failures (DB connection, Kafka broker
   unavailability), implement Spring Retry with exponential backoff before routing to DLT.

10. **Event Replay / Reprocessing Tooling** — Ability to replay events from a specific offset
    for recovery scenarios.

---

## AI Tool Usage

### Tools Used

| Tool              | Purpose                                                             |
|-------------------|---------------------------------------------------------------------|
| GitHub Copilot    | In-IDE code completion, boilerplate generation, exploring API options|

### What I Used AI For

1. **Documentation scaffolding** — Generating ADR templates, Mermaid diagram syntax, and markdown table structures
2. **Boilerplate code** — JPA entity annotations, record definitions, repository interfaces, Kafka configuration beans
3. **Test setup** — Testcontainers configuration patterns, `@DynamicPropertySource` setup, Awaitility usage
4. **API exploration** — Spring Kafka consumer/producer configuration options, Jackson serialization settings

### What Worked Well

- Accelerated repetitive boilerplate (entity fields, getters, constructor validation)
- Quickly generated Mermaid sequence diagram syntax (complex participant declarations)
- Helped explore Spring Kafka configuration options I wasn't immediately familiar with

### Limitations Encountered

- AI-generated domain logic required careful review — idempotency guards and state machine transitions needed manual design to ensure correctness
- Aggregate boundary decisions and CQRS event schema design were entirely manual — AI doesn't have enough context about cross-service implications
- Test scenarios for edge cases (race conditions, partial failures) needed manual reasoning about concurrency

### What Was Done Manually

- All architectural decisions (persistence choice, idempotency strategy, aggregate boundaries)
- Domain model design and state machines
- Cross-domain contract extension proposals
- Error handling classification and strategy
- Business rule encoding and validation logic
- Sequence diagram scenario design (identifying which cases to cover)

### Prompts & Session Transcript

The full conversation transcript with GitHub Copilot (covering architecture design, documentation
generation, and code scaffolding) is available upon request. Key prompts included:
- "Implement the IVP Command Processing Service with CQRS, Kafka, and PostgreSQL"
- "Create ADRs covering persistence, idempotency, Kafka topics, domain model, error handling, contract extensions, and event schemas"
- "Generate Mermaid sequence diagrams for all command and event flows including edge cases"
- "Verify documentation coverage against assignment requirements"


