# Sequence Diagram: Partial Fill Scenario

One order fills successfully, one order is rejected. The execution completes as `PARTIALLY_FILLED`.

## Scenario: Plan with AAPL $100 + GOOGL $50 — AAPL fills, GOOGL rejected

```mermaid
sequenceDiagram
    participant OD as Order Domain
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KIE as Kafka<br/>ivp-events

    Note over OD,KIE: Execution E1 exists with 2 orders:<br/>O1 (AAPL $100, PENDING)<br/>O2 (GOOGL $50, PENDING)

    Note over OD,KIE: ─── Order 1: AAPL fills ───

    OD->>KOE: OrderExecuted<br/>{orderId: O1, planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderExecuted (O1)
    IVP->>DB: Lookup execution E1
    DB-->>IVP: PlanExecution E1<br/>orders: [O1:PENDING, O2:PENDING]

    IVP->>IVP: O1.status == PENDING? YES
    IVP->>IVP: O1.markFilled()<br/>PENDING -> FILLED
    IVP->>DB: UPDATE O1 SET status='FILLED'

    IVP->>KIE: PlanOrderFilled<br/>{planId: P1, executionId: E1,<br/>orderId: O1, instrument: AAPL,<br/>amount: 100}

    IVP->>IVP: allOrdersResolved()?<br/>O1=FILLED, O2=PENDING<br/>NO - wait for O2

    Note over OD,KIE: ─── Order 2: GOOGL rejected ───

    OD->>KOE: OrderFailed<br/>{orderId: O2, reason: "insufficient liquidity",<br/>planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderFailed (O2)
    IVP->>DB: Lookup execution E1
    DB-->>IVP: PlanExecution E1<br/>orders: [O1:FILLED, O2:PENDING]

    IVP->>IVP: O2.status == PENDING? YES
    IVP->>IVP: O2.markRejected("insufficient liquidity")<br/>PENDING -> REJECTED
    IVP->>DB: UPDATE O2 SET status='REJECTED',<br/>failure_reason='insufficient liquidity'

    IVP->>KIE: PlanOrderRejected<br/>{planId: P1, executionId: E1,<br/>orderId: O2, instrument: GOOGL,<br/>amount: 50, reason: "insufficient liquidity"}

    Note over OD,KIE: ─── Completion Check ───

    IVP->>IVP: allOrdersResolved()?<br/>O1=FILLED, O2=REJECTED<br/>YES - all resolved!

    IVP->>IVP: computeResult()<br/>filled=1, rejected=1, total=2<br/>0 < filled < total<br/>result = PARTIALLY_FILLED

    IVP->>IVP: execution.complete()<br/>status: PENDING -> COMPLETED<br/>result = PARTIALLY_FILLED

    IVP->>DB: UPDATE execution E1<br/>SET status='COMPLETED',<br/>result='PARTIALLY_FILLED'

    IVP->>KIE: PlanExecutionCompleted<br/>{planId: P1, executionId: E1,<br/>executionDate: 2026-03-01,<br/>result: PARTIALLY_FILLED,<br/>totalOrders: 2,<br/>filledOrders: 1,<br/>rejectedOrders: 1}
```

## State Transitions

```
PlanOrder O1:  [PENDING] --OrderExecuted--> [FILLED]
PlanOrder O2:  [PENDING] --OrderFailed----> [REJECTED]
PlanExecution: [PENDING] --all resolved---> [COMPLETED] (PARTIALLY_FILLED)
```

## Key Observations

1. **Independent order processing:** O1 filling does NOT affect O2 processing. Each order is independent.
2. **Completion only after all orders resolve:** `PlanExecutionCompleted` is emitted only after BOTH O1 and O2 have results.
3. **Order arrival sequence doesn't matter:** If O2 failed first and O1 filled second, the same result (PARTIALLY_FILLED) would be produced.
4. **Each order result produces its own event:** `PlanOrderFilled` for O1, `PlanOrderRejected` for O2. These are emitted immediately, not batched.

## See Also

- [Fully Rejected Scenario](sequence-fully-rejected.md) — when all orders fail
- [Full Flow](sequence-full-flow.md) — complete lifecycle including creation
- [ADR-004: Domain Model](../architecture/ADR-004-domain-model-design.md) — execution result computation

