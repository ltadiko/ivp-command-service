# Sequence Diagram: Order Failed

## Happy Path (not last order)

```mermaid
sequenceDiagram
    participant OD as Order Domain
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KIE as Kafka<br/>ivp-events

    OD->>KOE: Produce OrderFailed<br/>{orderId, reason: "insufficient liquidity",<br/>planId, executionId}
    Note over KOE: key = orderId<br/>header: eventType=OrderFailed

    KOE->>IVP: Consume OrderFailed

    IVP->>DB: SELECT * FROM plan_executions<br/>WHERE execution_id = ?
    DB-->>IVP: PlanExecution with orders

    IVP->>IVP: Find PlanOrder by orderId

    IVP->>IVP: Check order.status == PENDING?
    Note over IVP: YES - proceed

    IVP->>IVP: order.markRejected("insufficient liquidity")<br/>status: PENDING -> REJECTED<br/>failureReason = "insufficient liquidity"

    IVP->>DB: UPDATE plan_orders<br/>SET status='REJECTED',<br/>failure_reason='insufficient liquidity'
    DB-->>IVP: OK

    IVP->>KIE: Produce PlanOrderRejected<br/>{eventId, planId, executionId,<br/>orderId, instrument, amount,<br/>reason: "insufficient liquidity", timestamp}
    Note over KIE: key = planId

    IVP->>IVP: Check allOrdersResolved()?
    Note over IVP: NO - other orders still PENDING

    IVP->>KOE: Acknowledge offset
```

## Happy Path (last order - triggers completion)

```mermaid
sequenceDiagram
    participant OD as Order Domain
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KIE as Kafka<br/>ivp-events

    OD->>KOE: Produce OrderFailed<br/>{orderId: "order-2", reason: "market closed"}

    KOE->>IVP: Consume OrderFailed

    IVP->>DB: Lookup PlanExecution
    DB-->>IVP: PlanExecution<br/>orders: [order-1: REJECTED, order-2: PENDING]

    IVP->>IVP: order-2.markRejected("market closed")<br/>PENDING -> REJECTED

    IVP->>DB: UPDATE plan_orders SET status='REJECTED'
    DB-->>IVP: OK

    IVP->>KIE: Produce PlanOrderRejected<br/>{orderId: "order-2", reason: "market closed"}

    IVP->>IVP: allOrdersResolved()?
    Note over IVP: YES - all orders REJECTED

    IVP->>IVP: execution.complete()<br/>status: PENDING -> COMPLETED<br/>result = FULLY_REJECTED

    IVP->>DB: UPDATE plan_executions<br/>SET status='COMPLETED', result='FULLY_REJECTED'
    DB-->>IVP: OK

    IVP->>KIE: Produce PlanExecutionCompleted<br/>{result: FULLY_REJECTED,<br/>totalOrders: 2, filledOrders: 0,<br/>rejectedOrders: 2}

    IVP->>KOE: Acknowledge offset
```

## Duplicate OrderFailed (Idempotent)

```mermaid
sequenceDiagram
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL

    KOE->>IVP: Consume OrderFailed (duplicate)<br/>{orderId, reason: "insufficient liquidity"}

    IVP->>DB: Lookup PlanExecution
    DB-->>IVP: PlanExecution with orders

    IVP->>IVP: Find PlanOrder by orderId

    IVP->>IVP: Check order.status == PENDING?
    Note over IVP: NO - status is already REJECTED

    Note over IVP: Log INFO<br/>"Order already processed with status=REJECTED, skipping"

    IVP->>KOE: Acknowledge offset
    Note over IVP: No state change<br/>No event emitted
```

## See Also

- [ADR-002: Idempotency Strategy](../architecture/ADR-002-idempotency-strategy.md) — PENDING guard
- [ADR-004: Domain Model](../architecture/ADR-004-domain-model-design.md) — PlanOrder state machine
- [Partial Fill Scenario](sequence-partial-fill.md) — mixed filled + rejected
- [Fully Rejected Scenario](sequence-fully-rejected.md) — all orders fail

