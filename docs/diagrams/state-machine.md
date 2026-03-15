# State Machine Diagrams

Visual state transitions for all domain entities.

## PlanOrder State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING : Order created<br/>(during ExecutePlan)
    
    PENDING --> FILLED : OrderExecuted event received
    PENDING --> REJECTED : OrderFailed event received
    
    FILLED --> [*]
    REJECTED --> [*]

    note right of PENDING
        Guard: status == PENDING
        Duplicate events for resolved
        orders are silently ignored
    end note

    note right of FILLED
        Terminal state
        No further transitions
    end note

    note right of REJECTED
        Terminal state
        failureReason is set
        No further transitions
    end note
```

### Transition Details

| From    | To       | Trigger        | Guard              | Side Effect                |
|---------|----------|----------------|--------------------|-----------------------------|
| -       | PENDING  | ExecutePlan    | -                  | PlanOrder record created    |
| PENDING | FILLED   | OrderExecuted  | status == PENDING  | PlanOrderFilled event emitted |
| PENDING | REJECTED | OrderFailed    | status == PENDING  | PlanOrderRejected event emitted, failureReason set |

### Idempotency

- `markFilled()` on a FILLED order: no-op, no event
- `markFilled()` on a REJECTED order: no-op, no event
- `markRejected()` on a FILLED order: no-op, no event
- `markRejected()` on a REJECTED order: no-op, no event

---

## PlanExecution State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING : Execution created<br/>(during ExecutePlan)
    
    PENDING --> COMPLETED : All orders resolved
    
    state COMPLETED {
        [*] --> FULLY_FILLED : all orders FILLED
        [*] --> PARTIALLY_FILLED : mix of FILLED + REJECTED
        [*] --> FULLY_REJECTED : all orders REJECTED
    }

    COMPLETED --> [*]

    note right of PENDING
        Orders are being processed
        by Order Domain.
        Waiting for all results.
    end note

    note right of COMPLETED
        complete() guard:
        status == PENDING
        Prevents duplicate
        PlanExecutionCompleted events
    end note
```

### Transition Details

| From    | To        | Trigger              | Guard                         | Side Effect                      |
|---------|-----------|----------------------|-------------------------------|----------------------------------|
| -       | PENDING   | ExecutePlan command   | Plan exists, no existing exec | Execution + orders created, CreateOrder commands emitted |
| PENDING | COMPLETED | Last order resolved   | allOrdersResolved() == true   | PlanExecutionCompleted event emitted |

### Result Computation

```
computeResult():
  filled  = count(orders where status == FILLED)
  total   = count(orders)

  if filled == total     → FULLY_FILLED
  if filled == 0         → FULLY_REJECTED
  else                   → PARTIALLY_FILLED
```

### Completion Trigger

The completion check happens after **every** order status change:

```
handleOrderExecuted(event):
  1. markFilled(order)
  2. emit PlanOrderFilled
  3. if allOrdersResolved() → complete execution

handleOrderFailed(event):
  1. markRejected(order)
  2. emit PlanOrderRejected
  3. if allOrdersResolved() → complete execution
```

---

## InvestmentPlan State Machine

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : CreatePlan command<br/>processed successfully

    note right of ACTIVE
        Currently the only state.
        Plan remains active indefinitely.
        Future: INACTIVE, SUSPENDED
    end note
```

### Future Extensions

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : CreatePlan

    ACTIVE --> SUSPENDED : SuspendPlan (future)
    SUSPENDED --> ACTIVE : ResumePlan (future)
    ACTIVE --> INACTIVE : DeactivatePlan (future)
    SUSPENDED --> INACTIVE : DeactivatePlan (future)

    INACTIVE --> [*]

    note right of SUSPENDED
        ExecutePlan commands
        would be rejected
    end note

    note right of INACTIVE
        Terminal state
        No executions allowed
    end note
```

---

## Combined View: Execution Lifecycle

```mermaid
stateDiagram-v2
    direction LR

    state "ExecutePlan Received" as EP
    state "Orders Created" as OC
    state "Waiting for Results" as WR
    state "Execution Complete" as EC

    [*] --> EP
    EP --> OC : Plan found,<br/>no duplicate execution

    state OC {
        [*] --> CreateOrder1 : AAPL $100
        [*] --> CreateOrder2 : GOOGL $50
    }

    OC --> WR : Orders saved,<br/>CreateOrder commands sent

    state WR {
        state "Order 1" as O1
        state "Order 2" as O2

        state O1 {
            [*] --> O1_PENDING
            O1_PENDING --> O1_FILLED
            O1_PENDING --> O1_REJECTED
        }

        state O2 {
            [*] --> O2_PENDING
            O2_PENDING --> O2_FILLED
            O2_PENDING --> O2_REJECTED
        }
    }

    WR --> EC : allOrdersResolved()

    state EC {
        [*] --> FULLY_FILLED
        [*] --> PARTIALLY_FILLED
        [*] --> FULLY_REJECTED
    }

    EC --> [*]
```

## See Also

- [ADR-004: Domain Model](../architecture/ADR-004-domain-model-design.md) — aggregate design
- [ADR-002: Idempotency](../architecture/ADR-002-idempotency-strategy.md) — guard conditions
- [Full Flow](sequence-full-flow.md) — end-to-end sequence

