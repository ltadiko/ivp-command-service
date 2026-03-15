# Sequence Diagram: Fully Filled Scenario

All orders in an execution succeed. The execution completes as `FULLY_FILLED`.

## Scenario: Plan with AAPL $100 + GOOGL $50 — both filled successfully

```mermaid
sequenceDiagram
    participant OD as Order Domain
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KIE as Kafka<br/>ivp-events

    Note over OD,KIE: Execution E1 exists with 2 orders:<br/>O1 (AAPL $100, PENDING)<br/>O2 (GOOGL $50, PENDING)

    Note over OD,KIE: ─── Order 1: AAPL filled ───

    OD->>KOE: OrderExecuted<br/>{orderId: O1, planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderExecuted (O1)
    IVP->>DB: Lookup execution E1
    DB-->>IVP: PlanExecution E1<br/>orders: [O1:PENDING, O2:PENDING]

    IVP->>IVP: O1.status == PENDING? YES
    IVP->>IVP: O1.markFilled()<br/>PENDING -> FILLED
    IVP->>DB: UPDATE O1 SET status='FILLED'

    IVP->>KIE: PlanOrderFilled<br/>{planId: P1, executionId: E1,<br/>orderId: O1, instrument: AAPL,<br/>amount: 100}

    IVP->>IVP: allOrdersResolved()?<br/>O1=FILLED, O2=PENDING<br/>NO - wait for O2

    Note over OD,KIE: ─── Order 2: GOOGL filled ───

    OD->>KOE: OrderExecuted<br/>{orderId: O2, planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderExecuted (O2)
    IVP->>DB: Lookup execution E1
    DB-->>IVP: PlanExecution E1<br/>orders: [O1:FILLED, O2:PENDING]

    IVP->>IVP: O2.status == PENDING? YES
    IVP->>IVP: O2.markFilled()<br/>PENDING -> FILLED
    IVP->>DB: UPDATE O2 SET status='FILLED'

    IVP->>KIE: PlanOrderFilled<br/>{planId: P1, executionId: E1,<br/>orderId: O2, instrument: GOOGL,<br/>amount: 50}

    Note over OD,KIE: ─── Completion Check ───

    IVP->>IVP: allOrdersResolved()?<br/>O1=FILLED, O2=FILLED<br/>YES - all resolved!

    IVP->>IVP: computeResult()<br/>filled=2, rejected=0, total=2<br/>filled == total<br/>result = FULLY_FILLED

    IVP->>IVP: execution.complete()<br/>status: PENDING -> COMPLETED<br/>result = FULLY_FILLED

    IVP->>DB: UPDATE execution E1<br/>SET status='COMPLETED',<br/>result='FULLY_FILLED'

    IVP->>KIE: PlanExecutionCompleted<br/>{planId: P1, executionId: E1,<br/>executionDate: 2026-03-01,<br/>result: FULLY_FILLED,<br/>totalOrders: 2,<br/>filledOrders: 2,<br/>rejectedOrders: 0}
```

## State Transitions

```
PlanOrder O1:  [PENDING] --OrderExecuted--> [FILLED]
PlanOrder O2:  [PENDING] --OrderExecuted--> [FILLED]
PlanExecution: [PENDING] --all resolved---> [COMPLETED] (FULLY_FILLED)
```

## Key Observations

1. **Both orders fill independently** — each OrderExecuted event is processed separately.
2. **Completion triggers only after the last order resolves** — the first OrderExecuted does NOT trigger PlanExecutionCompleted.
3. **All PlanOrderFilled events are emitted individually** — one per order, immediately upon processing.
4. **PlanExecutionCompleted is the final event** — emitted exactly once, after the last order result arrives.

## Comparison: All Three Outcomes

| Outcome            | O1 Status | O2 Status | filled | rejected | Result           |
|--------------------|-----------|-----------|--------|----------|------------------|
| **Fully Filled**   | FILLED    | FILLED    | 2      | 0        | FULLY_FILLED     |
| **Partial Fill**   | FILLED    | REJECTED  | 1      | 1        | PARTIALLY_FILLED |
| **Fully Rejected** | REJECTED  | REJECTED  | 0      | 2        | FULLY_REJECTED   |

## See Also

- [Partial Fill Scenario](sequence-partial-fill.md) — mixed results
- [Fully Rejected Scenario](sequence-fully-rejected.md) — all orders fail
- [Order Executed Flow](sequence-order-executed.md) — detailed single order fill
- [Full Flow](sequence-full-flow.md) — end-to-end lifecycle

