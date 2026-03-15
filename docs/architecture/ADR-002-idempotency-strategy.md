# ADR-002: Idempotency Strategy

**Status:** Accepted  
**Date:** 2026-03-12

---

## Context

Kafka provides **at-least-once delivery** guarantees. This means every inbound message — commands and events — may be delivered more than once due to:

- Consumer rebalancing during processing
- Network timeouts causing broker to redeliver
- Application restarts before offset commit

The IVP Command Service must handle every message idempotently: processing a message twice must produce the same outcome as processing it once.

## Decision

Use a **dual-layer idempotency strategy** combining database-level constraints with application-level guards.

## Strategy Per Message Type

### 1. CreatePlan Command

| Layer       | Mechanism                                                                   |
|-------------|-----------------------------------------------------------------------------|
| Application | Optional `idempotencyKey` field → deterministic UUID via `UUID.nameUUIDFromBytes(key.getBytes())` |
| Application | `planRepository.existsById(planId)` check — if exists, log and skip        |
| Database    | PK constraint on `plan_id` prevents duplicate insert                        |

**Flow:**
```
CreatePlan received
  ├─ idempotencyKey present? → planId = UUID.nameUUIDFromBytes(key)
  ├─ idempotencyKey absent?  → planId = UUID.randomUUID()
  ├─ planRepository.existsById(planId)?
  │   ├─ YES → log "Plan already exists (idempotent)", return
  │   └─ NO  → create plan, save, emit PlanCreated
```

**Why deterministic UUID?** Without it, duplicate `CreatePlan` commands (same payload, no key) generate different UUIDs and create duplicate plans. The `idempotencyKey` (typically set by the API Service, e.g., from a request ID) ensures the same command always maps to the same `planId`.

**Without idempotencyKey:** If the API Service doesn't provide one, we use `UUID.randomUUID()`. In this case, duplicate commands create separate plans — the API Service is responsible for deduplication at its layer.

### 2. ExecutePlan Command

| Layer       | Mechanism                                                                   |
|-------------|-----------------------------------------------------------------------------|
| Application | `executionRepository.existsByPlanIdAndExecutionDate(planId, date)` check    |
| Database    | `UNIQUE(plan_id, execution_date)` constraint on `plan_executions` table    |

**Flow:**
```
ExecutePlan received
  ├─ planRepository.findById(planId)?
  │   └─ NOT FOUND → throw PlanNotFoundException, skip
  ├─ executionRepository.existsByPlanIdAndExecutionDate(planId, date)?
  │   ├─ YES → log "Execution already exists (idempotent)", return
  │   └─ NO  → create execution + orders, save, emit CreateOrder commands
```

**Why both layers?**
- Application check: fast-path skip without hitting constraint violation (common case for retries)
- DB constraint: catches race conditions when two consumers process the same command concurrently

**Race condition scenario:**
```
Consumer A: existsByPlanIdAndExecutionDate → false
Consumer B: existsByPlanIdAndExecutionDate → false   (TOCTOU window)
Consumer A: save(execution) → SUCCESS
Consumer B: save(execution) → DataIntegrityViolationException → caught, treated as idempotent
```

### 3. OrderExecuted Event

| Layer       | Mechanism                                                                   |
|-------------|-----------------------------------------------------------------------------|
| Application | `order.getStatus() != OrderStatus.PENDING` guard in `PlanOrder.markFilled()`|

**Flow:**
```
OrderExecuted received
  ├─ Find PlanExecution by executionId (or orderId fallback)
  │   └─ NOT FOUND → log warning, skip
  ├─ Find PlanOrder by orderId within execution
  │   └─ NOT FOUND → log warning, skip
  ├─ order.getStatus() == PENDING?
  │   ├─ NO  → log "Already processed (idempotent)", return
  │   └─ YES → markFilled(), save, emit PlanOrderFilled
  ├─ All orders resolved?
  │   ├─ NO  → wait for remaining orders
  │   └─ YES → complete execution, emit PlanExecutionCompleted
```

**Why application-level only?** The order status transition is a single-field update on an existing row. There's no unique constraint to leverage. The `PENDING` guard ensures that a filled/rejected order cannot be re-processed.

### 4. OrderFailed Event

Identical strategy to OrderExecuted, with `markRejected(reason)` instead of `markFilled()`:

| Layer       | Mechanism                                                                   |
|-------------|-----------------------------------------------------------------------------|
| Application | `order.getStatus() != OrderStatus.PENDING` guard in `PlanOrder.markRejected()` |

### 5. PlanExecutionCompleted (Internal)

| Layer       | Mechanism                                                                   |
|-------------|-----------------------------------------------------------------------------|
| Application | `execution.getStatus() == ExecutionStatus.COMPLETED` guard in `complete()` |

**Why?** If two order events arrive nearly simultaneously (e.g., last two orders resolve in parallel), both threads might see `allOrdersResolved() == true`. The `COMPLETED` guard ensures only one thread emits `PlanExecutionCompleted`.

For additional safety, this should be wrapped in a pessimistic lock or `SELECT ... FOR UPDATE` on the execution row. In the current implementation, the `@Transactional` boundary + the sequential nature of single-partition Kafka consumption provides sufficient protection.

## Idempotency Matrix

| Message              | Duplicate Behavior                          | Mechanism                          |
|----------------------|---------------------------------------------|------------------------------------|
| CreatePlan (w/ key)  | Same planId → existsById → skip             | Deterministic UUID + PK            |
| CreatePlan (no key)  | New UUID → new plan (caller's responsibility)| N/A — by design                   |
| ExecutePlan          | Same plan+date → exists check → skip        | Unique constraint + app check      |
| OrderExecuted        | Same orderId → PENDING guard → skip         | Application guard on status        |
| OrderFailed          | Same orderId → PENDING guard → skip         | Application guard on status        |
| Completion emit      | Already COMPLETED → skip                    | Application guard on exec status   |

## Consequences

### Positive
- **No data corruption** from duplicate processing
- **No duplicate events** emitted to downstream consumers
- **Fast-path skipping** for common retry cases (application-level check)
- **Race-condition-proof** for critical paths (DB-level constraint)

### Negative
- **Slightly more complex** handler logic with dual checks
- **Constraint violation exceptions** are expected in rare race cases — must be caught and handled gracefully, not treated as errors

## References

- [ADR-001: Persistence Strategy](ADR-001-persistence-strategy.md) — schema constraints
- [Sequence: Create Plan](../diagrams/sequence-create-plan.md) — idempotent duplicate flow
- [Sequence: Execute Plan](../diagrams/sequence-execute-plan.md) — duplicate date flow
- [Sequence: Order Executed](../diagrams/sequence-order-executed.md) — duplicate event flow

