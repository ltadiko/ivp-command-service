# ADR-004: Domain Model Design

**Status:** Accepted  
**Date:** 2026-03-12

---

## Context

We need a domain model that captures the lifecycle of investment plans, their executions, and individual orders. The model must support clear aggregate boundaries, state machines with well-defined transitions, rich behavior in entities, and efficient querying for cross-domain event correlation.

## Decision

Use a **rich domain model** with three core entities organized into two aggregate boundaries. Leverage Java 21 features: **sealed interfaces** for closed type hierarchies on commands/events, **records** for immutable DTOs, and **pattern matching** for type-safe dispatch.

## Java 21 Type Design

### Sealed Interfaces for Message Types

Inbound commands, inbound events, and outbound events each form a **sealed interface** hierarchy (JEP 409). This provides:
- **Exhaustive `switch`** — the compiler ensures every subtype is handled (JEP 441)
- **Domain documentation** — the `permits` clause explicitly lists all valid message types per topic
- **Type safety** — prevents arbitrary classes from implementing the interface

```java
public sealed interface IvpCommand permits CreatePlanCommand, ExecutePlanCommand {}
public sealed interface OrderEvent permits OrderExecutedEvent, OrderFailedEvent {}
public sealed interface IvpEvent permits PlanCreatedEvent, PlanOrderFilledEvent,
                                         PlanOrderRejectedEvent, PlanExecutionCompletedEvent {}
```

### Records for Command/Event DTOs

All command and event DTOs are Java **records** (JEP 395):
- Immutable by design — no setters, all fields final
- Auto-generated `equals()`, `hashCode()`, `toString()`
- Native Jackson support in Spring Boot 4 (Jackson 2.18+)
- No Lombok needed for DTOs

### Why NOT Records for JPA Entities?

JPA entities (`InvestmentPlan`, `PlanExecution`, `PlanOrder`) remain regular classes because:
- **Mutable state** — status transitions (`markFilled()`, `complete()`) mutate fields
- **No-arg constructor** — JPA proxy instantiation requires it; records don't allow it
- **Non-final fields** — Hibernate writes via reflection

The `@Embeddable` value object `PlanInvestment` also remains a class for the same JPA reasons. Lombok is used only for these JPA entities (`@Getter`, `@NoArgsConstructor`).

## Aggregate Design

### Aggregate 1: InvestmentPlan (Root)

The plan definition. Created once, rarely modified.

```
InvestmentPlan (Aggregate Root)
  planId: UUID (PK)
  userId: UUID
  name: String
  executionDay: int (1-28)
  status: PlanStatus (ACTIVE)
  createdAt: Instant
  version: long (@Version, optimistic lock)
  investments: List<PlanInvestment> (Value Objects)
    instrument: String
    amount: BigDecimal
```

**Why separate from PlanExecution?** Plans are defined once and referenced by many executions. Keeping them as a separate aggregate avoids loading execution history when processing new commands.

**PlanInvestment as Value Object (@Embeddable):** Investments are part of the plan definition. They have no independent identity. `@ElementCollection` keeps them in a separate table without a separate entity lifecycle.

### Aggregate 2: PlanExecution (Root)

A single execution attempt for a specific date. Contains the orders created for that execution.

```
PlanExecution (Aggregate Root)
  executionId: UUID (PK)
  planId: UUID (logical reference, NOT a FK cascade)
  executionDate: LocalDate
  status: ExecutionStatus (PENDING -> COMPLETED)
  result: ExecutionResult (nullable, set on completion)
  orders: List<PlanOrder> (Entities, cascade ALL)
    orderId: UUID (PK)
    instrument: String
    amount: BigDecimal
    status: OrderStatus (PENDING -> FILLED | REJECTED)
    failureReason: String (nullable, set on REJECTED)
```

**Why separate aggregate?** Executions have their own lifecycle. Multiple executions exist for the same plan (different dates). Loading a plan should not load all historical executions.

**Why PlanOrder inside PlanExecution?** Orders are always created, queried, and modified in execution context. `allOrdersResolved()` check requires access to all orders. Cascade ensures co-persistence.

**Why `fetch=EAGER` for orders?** JPA defaults `@OneToMany` to `LAZY`, but every operation on a `PlanExecution` needs its orders — `allOrdersResolved()`, `findOrderById()`, `computeResult()`. Lazy fetching would cause N+1 queries or `LazyInitializationException` outside transaction boundaries. Order count is bounded by plan investments (typically 2-10), making eager loading both simple and efficient.

**planId as UUID (not JPA @ManyToOne):** Keeps aggregates independent. Loading an execution does not trigger a plan query.

## State Machines

### PlanOrder

```
            OrderExecuted
[PENDING] -----------------> [FILLED]
    |
    |       OrderFailed
    +----------------------> [REJECTED]
```

- `PENDING -> FILLED`: Guard: `status == PENDING`. Duplicate events silently ignored.
- `PENDING -> REJECTED`: Guard: `status == PENDING`. Duplicate events silently ignored.
- FILLED and REJECTED are terminal states.

### PlanExecution

```
                 all orders resolved
[PENDING] -----------------------------> [COMPLETED]
                                           result = FULLY_FILLED | PARTIALLY_FILLED | FULLY_REJECTED
```

Trigger: after each order status change, `allOrdersResolved()` is checked. Result is computed from the ratio of filled to rejected orders.

### InvestmentPlan

```
[*] --CreatePlan--> [ACTIVE]
```

Currently plans only transition to ACTIVE. Future: INACTIVE, SUSPENDED.

## Rich Domain Model (not Anemic)

| Entity          | Behavior                                                     |
|-----------------|--------------------------------------------------------------|
| InvestmentPlan  | Constructor validates inputs (name, investments, executionDay)|
| PlanInvestment  | Constructor validates instrument not blank, amount > 0       |
| PlanExecution   | addOrder(), allOrdersResolved(), computeResult(), complete() |
| PlanOrder       | markFilled(), markRejected(), isResolved()                   |

## Business Rules Encoded in the Model

### 1. Each instrument produces an independent order — a failed order must not affect others

Orders within a `PlanExecution` are independent entities. `markFilled()` and `markRejected()` operate on individual `PlanOrder` instances. There is no coupling between orders — a failed GOOGL order does not cancel or affect a pending AAPL order. This independence is structural: the loop in `ExecutePlanCommandHandler` creates separate `PlanOrder` records, and the `OrderEventHandler` processes each order event individually.

### 2. PlanExecutionCompleted is emitted only when ALL orders have a result

The `allOrdersResolved()` method checks that every `PlanOrder` in the execution has reached a terminal state (FILLED or REJECTED). Only when this returns `true` does the execution transition to COMPLETED and emit `PlanExecutionCompleted`. This means:
- If a plan has 5 investments and only 4 order results have arrived, no completion event is emitted
- The completion event carries the aggregate result (FULLY_FILLED, PARTIALLY_FILLED, or FULLY_REJECTED)

### 3. A plan cannot be executed twice for the same executionDate

Enforced at both DB level (unique constraint on `plan_id + execution_date`) and application level (exists check before insert). See [ADR-002](ADR-002-idempotency-strategy.md) for details.

## Invariants

| Invariant                                     | Enforced By                       |
|-----------------------------------------------|-----------------------------------|
| executionDay between 1 and 28                 | InvestmentPlan constructor        |
| investments not empty                         | InvestmentPlan constructor        |
| instrument not blank                          | PlanInvestment constructor        |
| amount > 0                                    | PlanInvestment constructor        |
| One execution per plan per date               | DB unique constraint + app check  |
| Order transitions only from PENDING           | markFilled()/markRejected() guard |
| Execution completes only once                 | complete() guard on status        |
| Each order is independent                     | Separate PlanOrder entities, no inter-order logic |
| Completion only when all orders have results  | allOrdersResolved() check         |

## Consequences

**Positive:** Clear boundaries, explicit state machines, rich entities, idempotent guards built-in.

**Negative:** Eager fetching of orders could be costly for large plans. No JPA FK between aggregates means manual lookups.

## References

- [ADR-001: Persistence Strategy](ADR-001-persistence-strategy.md)
- [ADR-002: Idempotency Strategy](ADR-002-idempotency-strategy.md)
- [State Machine Diagram](../diagrams/state-machine.md)

