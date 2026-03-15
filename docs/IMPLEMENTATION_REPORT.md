# Implementation Report

## Overview

This document tracks the implementation progress of the IVP Command Processing Service, including what has been completed, what issues were encountered, deviations from the original plan, and lessons learned.

---

## Implementation Progress

### Phase 0: Project Setup & Dependencies ✅

| Step | Deliverable | Status | Notes |
|------|-------------|--------|-------|
| 0.1 | `pom.xml` — remove webmvc, add Kafka/PG/Testcontainers | ✅ Done | Removed `spring-boot-starter-webmvc` and `spring-boot-starter-webmvc-test`. Added `spring-kafka`, `postgresql`, `jackson-datatype-jsr310`, `testcontainers:postgresql`, `testcontainers:kafka`, `spring-kafka-test`, `awaitility`. Added Testcontainers BOM in `<dependencyManagement>` for version management. |
| 0.2 | `application.properties` — full config | ✅ Done | `web-application-type=none`, virtual threads, datasource/Kafka local defaults, consumer/producer StringSerializer, topic names, `kafka.admin.fail-fast=false` |
| 0.3 | `KafkaTopicConfig.java` | ✅ Done | 4 `NewTopic` beans via `TopicBuilder` |
| 0.4 | `docker-compose.yml` | ✅ Done | PostgreSQL 17 + Kafka 7.9 (KRaft, no ZooKeeper) |

**Issues encountered:**

| Issue | Root Cause | Resolution |
|-------|-----------|------------|
| `testcontainers:postgresql` and `testcontainers:kafka` version missing | Spring Boot 4 parent BOM doesn't manage individual Testcontainers module versions | Added `testcontainers-bom` in `<dependencyManagement>` with version `1.20.4` |
| `testcontainers-junit-jupiter` artifact not found | Artifact ID changed in Testcontainers BOM | Changed to `junit-jupiter` (the correct artifact ID managed by `testcontainers-bom`) |
| Em-dash characters (`—`) in `.properties` comments | `.properties` files use ISO-8859-1 charset | Replaced `—` with `-` in all comment lines |
| `spring.jackson.serialization.write-dates-as-timestamps` not resolved | Hyphenated form not recognized in Spring Boot 4 | Changed to `write_dates_as_timestamps` (underscore form) |

---

### Phase 1: Domain Model ✅

| Step | Deliverable | Status | Notes |
|------|-------------|--------|-------|
| 1.1 | Enums: `PlanStatus`, `ExecutionStatus`, `OrderStatus`, `ExecutionResult` | ✅ Done | 4 files |
| 1.2 | `PlanInvestment.java` — `@Embeddable` value object | ✅ Done | Constructor validation for instrument (not blank) and amount (> 0) |
| 1.3 | `InvestmentPlan.java` — Aggregate root | ✅ Done | Static factory `create()` with validation, `@ElementCollection` for investments, `@Version` for optimistic locking |
| 1.4 | `PlanOrder.java` — Entity with state transitions | ✅ Done | `markFilled()` / `markRejected()` return `boolean` for idempotency |
| 1.5 | `PlanExecution.java` — Aggregate root | ✅ Done | `EAGER` fetch for orders, unique constraint on `(plan_id, execution_date)`, `complete()` computes result |
| 1.6 | Repositories | ✅ Done | `InvestmentPlanRepository` (standard), `PlanExecutionRepository` (custom JPQL `findByOrderId`) |
| — | Exceptions: `InvalidCommandException`, `PlanNotFoundException`, `DuplicateExecutionException` | ✅ Done | Moved to Phase 1 (needed by domain validation) |

**Tests:**

| Test Class | Tests | Status | Notes |
|-----------|-------|--------|-------|
| `PlanInvestmentTest` | 5 | ✅ Done | Valid inputs, blank/null instrument, zero/negative amount |
| `InvestmentPlanTest` | 8 | ✅ Done | Valid inputs, null userId, blank name, empty investments, day boundaries (0, 1, 28, 29) |
| `PlanOrderTest` | 9 | ✅ Done | markFilled/markRejected state transitions, idempotent guards, isResolved |
| `PlanExecutionTest` | 12 | ✅ Done | allOrdersResolved, computeResult (3 outcomes), complete idempotency, findOrderById |
| `PlanExecutionRepositoryTest` | 6 | ✅ Done | findByOrderId JPQL, existsByPlanIdAndExecutionDate, unique constraint violation |
| `TestcontainersConfiguration` | — | ✅ Updated | `@ServiceConnection` for PostgreSQL, `DynamicPropertyRegistrar` for Kafka |

**Issues encountered:**

| Issue | Root Cause | Resolution |
|-------|-----------|------------|
| `@DataJpaTest` and `@AutoConfigureTestDatabase` not found | Spring Boot 4 restructured test auto-configuration packages | Replaced with `@SpringBootTest` + `@Transactional` for repository tests — provides same rollback behavior with `@ServiceConnection` handling datasource |
| `Optional.get()` without `isPresent()` warning | IntelliJ code inspection | Used `hasValueSatisfying()` assertion instead |
| `get(0)` instead of `getFirst()` | Java 21 sequenced collection API | Changed to `getFirst()` — leverages Java 21 feature |
| `@Column(nullable = true)` redundant | JPA default is nullable | Removed explicit `nullable = true`, kept `@Column` annotation |
| `ApplicationContext failure threshold exceeded` | Context load fails once (first test), all subsequent tests skip | Root cause is Kafka/PostgreSQL `@ServiceConnection` wiring — resolved by using `DynamicPropertyRegistrar` for Kafka and adding `kafka.admin.fail-fast=false` |

---

### Phase 2: Kafka Infrastructure ✅

| Step | Deliverable | Status | Notes |
|------|-------------|--------|-------|
| 2.1 | Sealed interfaces + records (16 files) | ✅ Done | `IvpCommand` (sealed, 2 permits), `OrderEvent` (sealed, 2 permits), `IvpEvent` (sealed, 4 permits), plus DTO records, `OrderDirection` enum |
| 2.2 | Exceptions (already done in Phase 1) | ✅ Done | — |
| 2.3 | Producers: `IvpEventProducer`, `OrderCommandProducer` | ✅ Done | `KafkaTemplate<String, String>` + `ObjectMapper` for consistent serialization |
| 2.4 | Consumers: `IvpCommandConsumer`, `OrderEventConsumer` | ✅ Done | Sealed dispatch + pattern matching switch (Java 21), type header routing with payload inference fallback |
| — | Handler stubs: `CreatePlanCommandHandler`, `ExecutePlanCommandHandler`, `OrderEventHandler` | ✅ Done | Placeholder stubs so consumers compile; full implementation in Phase 3/4 |
| — | Unit tests: DTO serialization | ✅ Done | `CreatePlanCommandTest` (3 tests), `PlanExecutionCompletedEventTest` (2 tests) |

**Design decisions applied:**
- **`KafkaTemplate<String, String>`** with manual `ObjectMapper.writeValueAsString()` — avoids Spring Boot auto-configuration conflicts from having mixed `KafkaTemplate` types
- **Sealed interfaces** with `permits` — compiler enforces exhaustive `switch` in consumers; adding a new command/event type without a handler case is a compile error
- **Pattern matching `switch`** on both message types AND exception types in `IvpCommandConsumer.handleError()`
- **Payload inference fallback** — if `commandType`/`eventType` header is missing, inspects JSON fields to determine type
- **Handler stubs** created early so the full dependency chain compiles and context loads

---

### Phase 3: Command Handlers ✅

| Step | Deliverable | Status | Notes |
|------|-------------|--------|-------|
| 3.1 | `CreatePlanCommandHandler` | ✅ Done | Validate → resolve planId → idempotency check → persist → emit PlanCreated. `@Transactional` on `handle()`. Deterministic UUID from idempotency key. |
| 3.2 | `ExecutePlanCommandHandler` | ✅ Done | Lookup plan → idempotency check → create execution + orders → persist → emit CreateOrder commands. `@Transactional` on `handle()`. |
| — | Unit tests | ✅ Done | `CreatePlanCommandHandlerTest` (9 tests), `ExecutePlanCommandHandlerTest` (4 tests) |

**Issues encountered:**

| Issue | Root Cause | Resolution |
|-------|-----------|------------|
| `@Transactional self-invocation` warning | Calling `persistPlan()` from `handle()` on `this` bypasses Spring AOP proxy | Moved `@Transactional` to `handle()` method directly, inlined persistence logic |

---

### Phase 4: Order Event Handler ✅

| Step | Deliverable | Status | Notes |
|------|-------------|--------|-------|
| 4.1 | `OrderEventHandler` | ✅ Done | Dual-path lookup (executionId → direct, orderId → JPQL fallback), idempotent state transitions, completion detection with `ExecutionResult` computation |
| — | Unit tests | ✅ Done | `OrderEventHandlerTest` (11 tests) |

---

### Phase 5: Integration Tests ✅

| Step | Deliverable | Status | Notes |
|------|-------------|--------|-------|
| 5.1 | `BaseIntegrationTest` | ✅ Done | Abstract base with helpers: `sendCommand()`, `sendOrderEvent()`, `consumeFromTopic()`, `extractHeader()`. Uses `@DirtiesContext` for test isolation. |
| 5.2 | `CreatePlanIntegrationTest` (5 tests) | ✅ Done | Happy path, 3 validation failures, idempotency with same key twice |
| 5.3 | `ExecutePlanIntegrationTest` (3 tests) | ✅ Done | Happy path, unknown plan, duplicate date idempotency |
| 5.4 | `OrderResultIntegrationTest` (6 tests) | ✅ Done | OrderExecuted, OrderFailed, duplicate event idempotency, FULLY_FILLED, FULLY_REJECTED, PARTIALLY_FILLED |
| 5.5 | `FullFlowIntegrationTest` (1 test) | ✅ Done | Complete E2E: CreatePlan → ExecutePlan → OrderExecuted → OrderFailed → PlanExecutionCompleted(PARTIALLY_FILLED) |

---

## Deviations from Original Plan

| # | Original Plan | Actual Implementation | Reason |
|---|---------------|----------------------|--------|
| 1 | Testcontainers versions managed by Spring Boot parent | Added explicit `testcontainers-bom` in `<dependencyManagement>` | Spring Boot 4 parent doesn't manage `testcontainers:postgresql` and `testcontainers:kafka` module versions |
| 2 | `testcontainers-junit-jupiter` artifact | `junit-jupiter` artifact | Artifact ID differs in Testcontainers BOM |
| 3 | `@DataJpaTest` + `@AutoConfigureTestDatabase` for repository tests | `@SpringBootTest` + `@Transactional` | Spring Boot 4 moved/restructured JPA test annotations; `@SpringBootTest` + `@ServiceConnection` is the idiomatic approach |
| 4 | `@ServiceConnection` for both PostgreSQL and Kafka | Static singleton containers with `DynamicPropertyRegistrar` for both | `@ServiceConnection` with `@Bean`-based containers was not reliably wiring properties in Spring Boot 4. Static containers started in `static {}` block + `DynamicPropertyRegistrar` is the most robust pattern — containers are guaranteed running before context loads |
| 5 | Exceptions in Phase 2 | Exceptions created in Phase 1 | Domain model validation (`PlanInvestment`, `InvestmentPlan`) needs `InvalidCommandException` — natural to create alongside the entities |
| 6 | `spring.jackson.serialization.write-dates-as-timestamps` | `write_dates_as_timestamps` (underscore) | Hyphenated form not resolved by Spring Boot 4 property binding |
| 7 | No `spring.kafka.admin.fail-fast` property | Added `spring.kafka.admin.fail-fast=false` | Prevents `KafkaAdmin` from blocking application context startup when broker is unreachable |
| 8 | Explicit `hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect` | Removed — rely on auto-detection | Hibernate 7 (Spring Boot 4) may have renamed/restructured dialect classes; auto-detection from JDBC URL is the recommended approach |

---

## File Inventory

### Source Files Created (Phase 0 + Phase 1 + Phase 2)

```
src/main/java/com/fintech/ivpcommandservice/
├── IvpCommandServiceApplication.java          (existing - unchanged)
├── config/
│   └── KafkaTopicConfig.java                  ✅ Phase 0
├── command/
│   ├── inbound/
│   │   ├── IvpCommand.java                    ✅ Phase 2 (sealed interface)
│   │   ├── PlanInvestmentDto.java             ✅ Phase 2 (record)
│   │   ├── CreatePlanCommand.java             ✅ Phase 2 (record implements IvpCommand)
│   │   └── ExecutePlanCommand.java            ✅ Phase 2 (record implements IvpCommand)
│   └── outbound/
│       ├── OrderDirection.java                ✅ Phase 2 (enum)
│       └── CreateOrderCommand.java            ✅ Phase 2 (record)
├── domain/
│   ├── model/
│   │   ├── PlanStatus.java                    ✅ Phase 1 (enum)
│   │   ├── ExecutionStatus.java               ✅ Phase 1 (enum)
│   │   ├── OrderStatus.java                   ✅ Phase 1 (enum)
│   │   ├── ExecutionResult.java               ✅ Phase 1 (enum)
│   │   ├── PlanInvestment.java                ✅ Phase 1 (@Embeddable)
│   │   ├── InvestmentPlan.java                ✅ Phase 1 (@Entity)
│   │   ├── PlanOrder.java                     ✅ Phase 1 (@Entity)
│   │   └── PlanExecution.java                 ✅ Phase 1 (@Entity)
│   └── repository/
│       ├── InvestmentPlanRepository.java       ✅ Phase 1
│       └── PlanExecutionRepository.java        ✅ Phase 1
├── event/
│   ├── inbound/
│   │   ├── OrderEvent.java                    ✅ Phase 2 (sealed interface)
│   │   ├── OrderExecutedEvent.java            ✅ Phase 2 (record implements OrderEvent)
│   │   └── OrderFailedEvent.java              ✅ Phase 2 (record implements OrderEvent)
│   └── outbound/
│       ├── IvpEvent.java                      ✅ Phase 2 (sealed interface)
│       ├── PlanCreatedEvent.java              ✅ Phase 2 (record implements IvpEvent)
│       ├── PlanOrderFilledEvent.java          ✅ Phase 2 (record implements IvpEvent)
│       ├── PlanOrderRejectedEvent.java        ✅ Phase 2 (record implements IvpEvent)
│       └── PlanExecutionCompletedEvent.java   ✅ Phase 2 (record implements IvpEvent)
├── exception/
│   ├── InvalidCommandException.java           ✅ Phase 1
│   ├── PlanNotFoundException.java             ✅ Phase 1
│   └── DuplicateExecutionException.java       ✅ Phase 1
├── handler/
│   ├── CreatePlanCommandHandler.java          ✅ Phase 3
│   ├── ExecutePlanCommandHandler.java         ✅ Phase 3
│   └── OrderEventHandler.java                 ✅ Phase 4
└── kafka/
    ├── consumer/
    │   ├── IvpCommandConsumer.java            ✅ Phase 2
    │   └── OrderEventConsumer.java            ✅ Phase 2
    └── producer/
        ├── IvpEventProducer.java              ✅ Phase 2
        └── OrderCommandProducer.java          ✅ Phase 2
```

### Test Files Created/Updated

```
src/test/java/com/fintech/ivpcommandservice/
├── TestcontainersConfiguration.java           ✅ UPDATED (@ServiceConnection + DynamicPropertyRegistrar)
├── IvpCommandServiceApplicationTests.java     (existing - unchanged)
├── TestIvpCommandServiceApplication.java      (existing - unchanged)
├── command/
│   └── inbound/
│       └── CreatePlanCommandTest.java         ✅ Phase 2 (3 tests)
├── domain/
│   ├── model/
│   │   ├── PlanInvestmentTest.java             ✅ Phase 1 (5 tests)
│   │   ├── InvestmentPlanTest.java             ✅ Phase 1 (8 tests)
│   │   ├── PlanOrderTest.java                 ✅ Phase 1 (9 tests)
│   │   └── PlanExecutionTest.java             ✅ Phase 1 (12 tests)
│   └── repository/
│       └── PlanExecutionRepositoryTest.java   ✅ Phase 1 (6 tests)
├── event/
│   └── outbound/
│       └── PlanExecutionCompletedEventTest.java ✅ Phase 2 (2 tests)
└── handler/
    ├── CreatePlanCommandHandlerTest.java       ✅ Phase 3 (9 tests)
    ├── ExecutePlanCommandHandlerTest.java      ✅ Phase 3 (4 tests)
    └── OrderEventHandlerTest.java             ✅ Phase 4 (11 tests)

src/test/java/com/fintech/ivpcommandservice/integration/
├── BaseIntegrationTest.java                   ✅ Phase 5 (abstract base)
├── CreatePlanIntegrationTest.java             ✅ Phase 5 (5 tests)
├── ExecutePlanIntegrationTest.java            ✅ Phase 5 (3 tests)
├── OrderResultIntegrationTest.java            ✅ Phase 5 (6 tests)
└── FullFlowIntegrationTest.java               ✅ Phase 5 (1 test)
```

### Configuration & Infrastructure Files

```
(project root)
├── pom.xml                                    ✅ UPDATED (deps)
├── docker-compose.yml                         ✅ NEW
└── src/main/resources/
    └── application.properties                 ✅ UPDATED (full config)
```

---

## Test Progress

| Category | Planned | Implemented | Status |
|----------|---------|-------------|--------|
| Domain: PlanInvestment | 5 | 5 | ✅ |
| Domain: InvestmentPlan | 8 | 8 | ✅ |
| Domain: PlanOrder | 9 | 9 | ✅ |
| Domain: PlanExecution | 12 | 12 | ✅ |
| Repository: PlanExecutionRepository | 6 | 6 | ✅ |
| DTO Serialization | 5 | 5 | ✅ |
| CreatePlanCommandHandler | 9 | 9 | ✅ |
| ExecutePlanCommandHandler | 4 | 4 | ✅ |
| OrderEventHandler | 11 | 11 | ✅ |
| Create Plan (E2E) | 5 | 5 | ✅ |
| Execute Plan (E2E) | 3 | 3 | ✅ |
| Order Results (E2E) | 6 | 6 | ✅ |
| Full Flow (E2E) | 1 | 1 | ✅ |
| **Total** | **84** | **84** | **100%** |

---

## Lessons Learned

### Spring Boot 4 Specifics

1. **Testcontainers module versions** — Spring Boot 4's parent BOM manages `spring-boot-testcontainers` but not individual Testcontainers modules (`postgresql`, `kafka`). Always add the `testcontainers-bom` explicitly.

2. **`@ServiceConnection` reliability** — `@ServiceConnection` on `@Bean` methods in `@TestConfiguration` was not reliably wiring properties in Spring Boot 4. The most robust pattern is **static singleton containers** started in a `static {}` block, with `DynamicPropertyRegistrar` to inject connection properties. This guarantees containers are running before Spring context initialization.

3. **`@DataJpaTest` package changes** — Spring Boot 4 restructured test slice annotations. `@SpringBootTest` + `@Transactional` is a more portable alternative.

4. **Property format** — Some Jackson properties use underscore (`write_dates_as_timestamps`) rather than hyphen format in Spring Boot 4.

5. **Non-web applications** — Removing `spring-boot-starter-webmvc` requires adding `jackson-datatype-jsr310` explicitly (it was transitively provided via `spring-boot-starter-json` → `spring-boot-starter-web`).

6. **Hibernate dialect auto-detection** — In Spring Boot 4 / Hibernate 7, do not hardcode `hibernate.dialect`. Let Hibernate auto-detect from the JDBC URL. Dialect class names may have changed between Hibernate 6 and 7.

### Architecture Decisions Validated

1. **Static factory methods** on entities work well for enforcing invariants — all validation happens at creation time.
2. **Boolean return values** from state transition methods (`markFilled`, `markRejected`, `complete`) cleanly enable idempotent event emission in handlers.
3. **EAGER fetch** on `PlanExecution.orders` is justified — every aggregate operation needs the orders, and the collection is bounded (typically 2-10 items).
4. **Unique constraint** on `(plan_id, execution_date)` provides DB-level idempotency for plan execution, complementing the application-level `existsByPlanIdAndExecutionDate` check.

---

## Next Steps

All 5 phases are complete. Remaining tasks:

1. **Run `mvn clean install`** — Verify all 84 tests pass (69 unit + 15 integration)
2. **Update README.md** — Finalize build/run/test instructions, design decisions, and AI tools section
3. **Final review** — Clean up any unused imports, ensure code quality

---

## Demo Infrastructure

| Service | Image | Port | Purpose |
|---------|-------|------|---------|
| PostgreSQL | `postgres:17-alpine` | 5432 | Persistent storage |
| Kafka (KRaft) | `confluentinc/cp-kafka:7.9.0` | 9092 | Event streaming |
| Kafka UI | `provectuslabs/kafka-ui:latest` | 8090 | Message publishing & topic browsing |

**Demo guide:** See [DEMO_GUIDE.md](DEMO_GUIDE.md) for step-by-step walkthrough with sample messages covering:
- Full happy path (CreatePlan → ExecutePlan → OrderExecuted/OrderFailed → PlanExecutionCompleted)
- All 3 execution outcomes (FULLY_FILLED, PARTIALLY_FILLED, FULLY_REJECTED)
- Idempotency demonstrations (duplicate commands and events)
- Error handling (invalid commands, unknown plan)

