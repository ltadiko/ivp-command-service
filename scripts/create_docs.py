import os

base = os.path.dirname(os.path.abspath(__file__))
proj = os.path.dirname(base)

def write(path, content):
    full = os.path.join(proj, path)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, 'w') as f:
        f.write(content)
    print(f'Created: {path} ({len(content)} bytes)')

# ADR-004
write('docs/architecture/ADR-004-domain-model-design.md', """# ADR-004: Domain Model Design

**Status:** Accepted
**Date:** 2026-03-12

---

## Context

We need a domain model that captures the lifecycle of investment plans, their executions, and individual orders. The model must support clear aggregate boundaries, state machines with well-defined transitions, rich behavior in entities, and efficient querying for cross-domain event correlation.

## Decision

Use a **rich domain model** with three core entities organized into two aggregate boundaries.

## Aggregate Design

### Aggregate 1: InvestmentPlan (Root)

The plan definition. Created once, rarely modified.

```
InvestmentPlan (Aggregate Root)
+-- planId: UUID (PK)
+-- userId: UUID
+-- name: String
+-- executionDay: int (1-28)
+-- status: PlanStatus (ACTIVE)
+-- createdAt: Instant
+-- version: long (@Version, optimistic lock)
+-- investments: List<PlanInvestment> (Value Objects)
     +-- instrument: String
     +-- amount: BigDecimal
```

**Why separate from PlanExecution?** Plans are defined once and referenced by many executions. Keeping them as a separate aggregate avoids loading execution history when processing new commands.

**PlanInvestment as Value Object (@Embeddable):** Investments are part of the plan definition. They have no independent identity. Using `@ElementCollection` keeps them in a separate table without a separate entity lifecycle.

### Aggregate 2: PlanExecution (Root)

A single execution attempt for a specific date. Contains the orders created for that execution.

```
PlanExecution (Aggregate Root)
+-- executionId: UUID (PK)
+-- planId: UUID (logical reference, NOT a FK cascade)
+-- executionDate: LocalDate
+-- status: ExecutionStatus (PENDING -> COMPLETED)
+-- result: ExecutionResult (nullable, set on completion)
+-- orders: List<PlanOrder> (Entities, cascade ALL)
     +-- orderId: UUID (PK)
     +-- instrument: String
     +-- amount: BigDecimal
     +-- status: OrderStatus (PENDING -> FILLED | REJECTED)
     +-- failureReason: String (nullable, set on REJECTED)
```

**Why PlanExecution is a separate aggregate?** Executions have their own lifecycle independent of the plan definition. Multiple executions exist for the same plan (different dates). Loading a plan should not load all historical executions.

**Why PlanOrder is inside the PlanExecution aggregate?** Orders are always created, queried, and modified in the context of their execution. The `allOrdersResolved()` check requires access to all orders. Cascade ensures orders are persisted/deleted with their execution.

**planId as UUID reference (not JPA @ManyToOne):** We deliberately avoid a JPA relationship between PlanExecution and InvestmentPlan. This keeps aggregates independent — loading an execution does not trigger a plan query.

## State Machines

### PlanOrder State Machine

```
            OrderExecuted
[PENDING] -----------------> [FILLED]
    |
    |       OrderFailed
    +----------------------> [REJECTED]
```

**Transitions:**
- `PENDING -> FILLED`: triggered by `OrderExecuted` event. Guard: `status == PENDING`
- `PENDING -> REJECTED`: triggered by `OrderFailed` event. Guard: `status == PENDING`
- Once in FILLED or REJECTED, no further transitions (terminal states)
- Duplicate events for already-resolved orders are silently ignored (idempotent)

**Behavior in entity:**
```java
public void markFilled() {
    if (this.status != OrderStatus.PENDING) return; // idempotent guard
    this.status = OrderStatus.FILLED;
}

public void markRejected(String reason) {
    if (this.status != OrderStatus.PENDING) return; // idempotent guard
    this.status = OrderStatus.REJECTED;
    this.failureReason = reason;
}
```

### PlanExecution State Machine

```
                    all orders resolved
[PENDING] ----------------------------------> [COMPLETED]
                                                +-- result = FULLY_FILLED
                                                +-- result = PARTIALLY_FILLED
                                                +-- result = FULLY_REJECTED
```

**Transition trigger:** After each order status change, `allOrdersResolved()` is checked. When all orders are terminal (FILLED or REJECTED), execution transitions to COMPLETED.

**Result computation:**
```java
public ExecutionResult computeResult() {
    long filled = orders.stream()
        .filter(o -> o.getStatus() == OrderStatus.FILLED).count();
    if (filled == orders.size()) return FULLY_FILLED;
    if (filled == 0) return FULLY_REJECTED;
    return PARTIALLY_FILLED;
}
```

### InvestmentPlan State Machine

```
[*] --CreatePlan--> [ACTIVE]
```

Currently plans are only created and remain ACTIVE. Future extensions: INACTIVE, SUSPENDED.

## Design Principles

### Rich Domain Model (not Anemic)

| Entity          | Behavior                                                     |
|-----------------|--------------------------------------------------------------|
| InvestmentPlan  | Constructor validates inputs (name, investments, executionDay)|
| PlanInvestment  | Constructor validates instrument not blank, amount > 0       |
| PlanExecution   | addOrder(), allOrdersResolved(), computeResult(), complete() |
| PlanOrder       | markFilled(), markRejected(), isResolved()                   |

### Invariants Enforced

| Invariant                                   | Enforced By                             |
|---------------------------------------------|-----------------------------------------|
| executionDay between 1 and 28               | InvestmentPlan constructor              |
| investments list is not empty               | InvestmentPlan constructor              |
| instrument is not blank                     | PlanInvestment constructor              |
| amount is positive                          | PlanInvestment constructor              |
| One execution per plan per date             | DB unique constraint + app check        |
| Order transitions only from PENDING         | markFilled() / markRejected() guard     |
| Execution completes only once               | complete() guard on PENDING status      |

## Consequences

### Positive
- Clear aggregate boundaries prevent unintended coupling
- State machines make transitions explicit and testable
- Rich entities encapsulate business rules
- Idempotent guards built into domain methods

### Negative
- Eager fetching of orders within execution could be costly for plans with many investments
- No JPA relationship between Plan and Execution means manual lookups

## References

- [ADR-001: Persistence Strategy](ADR-001-persistence-strategy.md) - schema design
- [State Machine Diagram](../diagrams/state-machine.md) - visual state transitions
- [ADR-002: Idempotency Strategy](ADR-002-idempotency-strategy.md) - guards in domain methods
""")

print('ADR-004 done')

