# ADR-001: Persistence Strategy

**Status:** Accepted  
**Date:** 2026-03-12

---

## Context

The IVP Command Service needs durable storage for Investment Plans, Plan Executions, and Plan Orders. Requirements:

1. **Idempotency enforcement** via unique constraints (one execution per plan per date)
2. **ACID transactions** — atomic creation of execution + N orders
3. **Concurrent access safety** — Kafka consumers may process messages for the same plan concurrently
4. **Query efficiency** — lookup executions by orderId for order event correlation
5. **Testability** — production-realistic behavior in integration tests

### Options Considered

| Option         | Pros                                   | Cons                                           |
|----------------|----------------------------------------|------------------------------------------------|
| **In-memory**  | Fast, no infra                         | No durability, no constraints, lost on restart |
| **H2**         | SQL, embedded, fast tests              | Not production-realistic, dialect differences  |
| **PostgreSQL** | Full ACID, rich constraints, production| Requires Docker for tests                      |

## Decision

**Use PostgreSQL with Spring Data JPA**, running in Testcontainers for integration tests.

## Rationale

### 1. Unique Constraints for Idempotency

```sql
ALTER TABLE plan_executions
  ADD CONSTRAINT uk_plan_execution_date UNIQUE (plan_id, execution_date);
```

Kafka at-least-once delivery and partition rebalancing mean duplicate commands will arrive. Application-level checks have TOCTOU races. DB constraints eliminate this entirely — a duplicate `INSERT` throws `DataIntegrityViolationException`, which the handler catches and treats as an idempotent no-op.

### 2. ACID Transactions

Executing a plan atomically creates `PlanExecution` + N `PlanOrder` records. If any order record creation fails, the entire execution rolls back via Spring `@Transactional` + PostgreSQL transaction support.

### 3. Optimistic Locking

```java
@Version
private Long version;
```

The `InvestmentPlan` entity uses `@Version` for optimistic locking. Concurrent modifications throw `OptimisticLockException` — lighter than pessimistic locking, avoids database-level row locks.

### 4. Order Correlation Queries

When `OrderExecuted`/`OrderFailed` events arrive, we need to find the execution containing that order:

```sql
SELECT e.* FROM plan_executions e
  JOIN plan_orders o ON o.execution_id = e.execution_id
  WHERE o.order_id = :orderId
```

Efficient with PK index on `plan_orders.order_id`. With the extended contract (containing `executionId`), we can do a direct PK lookup on `plan_executions` instead.

### 5. Testcontainers with Spring Boot 4 `@ServiceConnection`

Real PostgreSQL in tests — same dialect, same constraint behavior, same transaction isolation as production. Spring Boot 4's `@ServiceConnection` annotation auto-wires `spring.datasource.*` properties from the container — no manual `@DynamicPropertySource` needed:

```java
@Bean
@ServiceConnection
PostgreSQLContainer<?> postgres() {
    return new PostgreSQLContainer<>("postgres:16-alpine");
}
// Spring Boot 4 auto-detects the container type and configures datasource URL, username, password
```

## Schema Design

### Table: investment_plans

| Column         | Type          | Constraints                    |
|----------------|---------------|--------------------------------|
| plan_id        | UUID          | PK, NOT NULL                   |
| user_id        | UUID          | NOT NULL                       |
| name           | VARCHAR(255)  | NOT NULL                       |
| execution_day  | INT           | NOT NULL, CHECK (1..28)        |
| status         | VARCHAR(20)   | NOT NULL (ACTIVE)              |
| created_at     | TIMESTAMP     | NOT NULL                       |
| version        | BIGINT        | NOT NULL (optimistic lock)     |

### Table: plan_investments (element collection)

| Column     | Type          | Constraints              |
|------------|---------------|--------------------------|
| plan_id    | UUID          | FK → investment_plans    |
| instrument | VARCHAR(50)   | NOT NULL                 |
| amount     | DECIMAL(19,4) | NOT NULL                 |

### Table: plan_executions

| Column         | Type        | Constraints                   |
|----------------|-------------|-------------------------------|
| execution_id   | UUID        | PK, NOT NULL                  |
| plan_id        | UUID        | NOT NULL                      |
| execution_date | DATE        | NOT NULL                      |
| status         | VARCHAR(20) | NOT NULL                      |
| result         | VARCHAR(30) | NULLABLE (set on completion)  |
| **UNIQUE**     |             | **(plan_id, execution_date)** |

### Table: plan_orders

| Column         | Type          | Constraints                   |
|----------------|---------------|-------------------------------|
| order_id       | UUID          | PK, NOT NULL                  |
| execution_id   | UUID          | FK → plan_executions          |
| instrument     | VARCHAR(50)   | NOT NULL                      |
| amount         | DECIMAL(19,4) | NOT NULL                      |
| status         | VARCHAR(20)   | NOT NULL                      |
| failure_reason | TEXT          | NULLABLE                      |

## Consequences

### Positive
- DB-guaranteed idempotency — no TOCTOU races
- ACID transactions protect multi-record state changes
- Production-realistic tests via Testcontainers
- Rich query support for order correlation
- Optimistic locking prevents lost updates without row locks

### Negative
- Docker required for running tests
- Flyway/Liquibase recommended for production schema migrations
- Slightly slower tests than H2 (mitigated by container reuse)

### Risks
- Connection pool exhaustion under high load — configure HikariCP appropriately. With virtual threads enabled (`spring.threads.virtual.enabled=true`), Kafka consumers no longer pin platform threads during DB I/O, but the connection pool remains the bottleneck — size it based on expected concurrency.
- Schema drift — mitigate with versioned Flyway migrations

## References

- [ADR-002: Idempotency Strategy](ADR-002-idempotency-strategy.md)
- [State Machine Diagram](../diagrams/state-machine.md)

