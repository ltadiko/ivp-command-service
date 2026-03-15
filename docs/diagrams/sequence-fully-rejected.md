# Sequence Diagram: Fully Rejected Scenario

All orders in an execution fail. The execution completes as `FULLY_REJECTED`.

## Scenario: Plan with AAPL $100 + GOOGL $50 — both rejected

```mermaid
sequenceDiagram
    participant OD as Order Domain
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KIE as Kafka<br/>ivp-events

    Note over OD,KIE: Execution E1 exists with 2 orders:<br/>O1 (AAPL $100, PENDING)<br/>O2 (GOOGL $50, PENDING)

    Note over OD,KIE: ─── Order 1: AAPL rejected ───

    OD->>KOE: OrderFailed<br/>{orderId: O1, reason: "market closed",<br/>planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderFailed (O1)
    IVP->>DB: Lookup execution E1
    DB-->>IVP: PlanExecution E1<br/>orders: [O1:PENDING, O2:PENDING]

    IVP->>IVP: O1.status == PENDING? YES
    IVP->>IVP: O1.markRejected("market closed")<br/>PENDING -> REJECTED
    IVP->>DB: UPDATE O1 SET status='REJECTED',<br/>failure_reason='market closed'

    IVP->>KIE: PlanOrderRejected<br/>{planId: P1, orderId: O1,<br/>instrument: AAPL, amount: 100,<br/>reason: "market closed"}

    IVP->>IVP: allOrdersResolved()?<br/>O1=REJECTED, O2=PENDING<br/>NO - wait for O2

    Note over OD,KIE: ─── Order 2: GOOGL rejected ───

    OD->>KOE: OrderFailed<br/>{orderId: O2, reason: "market closed",<br/>planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderFailed (O2)
    IVP->>DB: Lookup execution E1
    DB-->>IVP: PlanExecution E1<br/>orders: [O1:REJECTED, O2:PENDING]

    IVP->>IVP: O2.status == PENDING? YES
    IVP->>IVP: O2.markRejected("market closed")<br/>PENDING -> REJECTED
    IVP->>DB: UPDATE O2 SET status='REJECTED',<br/>failure_reason='market closed'

    IVP->>KIE: PlanOrderRejected<br/>{planId: P1, orderId: O2,<br/>instrument: GOOGL, amount: 50,<br/>reason: "market closed"}

    Note over OD,KIE: ─── Completion ───

    IVP->>IVP: allOrdersResolved()?<br/>O1=REJECTED, O2=REJECTED<br/>YES - all resolved!

    IVP->>IVP: computeResult()<br/>filled=0, rejected=2, total=2<br/>filled == 0<br/>result = FULLY_REJECTED

    IVP->>IVP: execution.complete()<br/>PENDING -> COMPLETED

    IVP->>DB: UPDATE execution E1<br/>SET status='COMPLETED',<br/>result='FULLY_REJECTED'

    IVP->>KIE: PlanExecutionCompleted<br/>{planId: P1, executionId: E1,<br/>executionDate: 2026-03-01,<br/>result: FULLY_REJECTED,<br/>totalOrders: 2,<br/>filledOrders: 0,<br/>rejectedOrders: 2}
```

## State Transitions

```
PlanOrder O1:  [PENDING] --OrderFailed--> [REJECTED]
PlanOrder O2:  [PENDING] --OrderFailed--> [REJECTED]
PlanExecution: [PENDING] --all resolved-> [COMPLETED] (FULLY_REJECTED)
```

## Comparison: All Three Outcomes

| Outcome            | O1 Status | O2 Status | filled | rejected | Result           |
|--------------------|-----------|-----------|--------|----------|------------------|
| **Fully Filled**   | FILLED    | FILLED    | 2      | 0        | FULLY_FILLED     |
| **Partial Fill**   | FILLED    | REJECTED  | 1      | 1        | PARTIALLY_FILLED |
| **Fully Rejected** | REJECTED  | REJECTED  | 0      | 2        | FULLY_REJECTED   |

## See Also

- [Partial Fill Scenario](sequence-partial-fill.md) — mixed results
- [Order Failed Flow](sequence-order-failed.md) — detailed single order failure
- [Full Flow](sequence-full-flow.md) — end-to-end with partial fill

