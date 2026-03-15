# Sequence Diagram: Order Executed

## Happy Path (not last order)

```mermaid
sequenceDiagram
    participant OD as Order Domain
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KIE as Kafka<br/>ivp-events

    OD->>KOE: Produce OrderExecuted<br/>{orderId, planId, executionId}
    Note over KOE: key = orderId<br/>header: eventType=OrderExecuted

    KOE->>IVP: Consume OrderExecuted

    IVP->>DB: SELECT * FROM plan_executions<br/>WHERE execution_id = ?
    Note over IVP: Direct PK lookup<br/>(executionId from extended contract)
    DB-->>IVP: PlanExecution with orders

    IVP->>IVP: Find PlanOrder by orderId<br/>within execution.orders

    IVP->>IVP: Check order.status == PENDING?
    Note over IVP: YES - proceed

    IVP->>IVP: order.markFilled()<br/>status: PENDING -> FILLED

    IVP->>DB: UPDATE plan_orders SET status='FILLED'<br/>WHERE order_id = ?
    DB-->>IVP: OK

    IVP->>KIE: Produce PlanOrderFilled<br/>{eventId, planId, executionId,<br/>orderId, instrument, amount, timestamp}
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

    OD->>KOE: Produce OrderExecuted<br/>{orderId: "order-2", planId, executionId}

    KOE->>IVP: Consume OrderExecuted

    IVP->>DB: Lookup PlanExecution
    DB-->>IVP: PlanExecution<br/>orders: [order-1: FILLED, order-2: PENDING]

    IVP->>IVP: order-2.markFilled()<br/>PENDING -> FILLED

    IVP->>DB: UPDATE plan_orders SET status='FILLED'
    DB-->>IVP: OK

    IVP->>KIE: Produce PlanOrderFilled<br/>{orderId: "order-2", instrument, ...}

    IVP->>IVP: allOrdersResolved()?
    Note over IVP: YES - all orders are FILLED

    IVP->>IVP: execution.complete()<br/>status: PENDING -> COMPLETED<br/>result = computeResult() = FULLY_FILLED

    IVP->>DB: UPDATE plan_executions<br/>SET status='COMPLETED', result='FULLY_FILLED'
    DB-->>IVP: OK

    IVP->>KIE: Produce PlanExecutionCompleted<br/>{eventId, planId, executionId,<br/>executionDate, result: FULLY_FILLED,<br/>totalOrders: 2, filledOrders: 2,<br/>rejectedOrders: 0, timestamp}

    IVP->>KOE: Acknowledge offset
```

## Duplicate OrderExecuted (Idempotent)

```mermaid
sequenceDiagram
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL

    KOE->>IVP: Consume OrderExecuted (duplicate)<br/>{orderId, planId, executionId}

    IVP->>DB: Lookup PlanExecution
    DB-->>IVP: PlanExecution with orders

    IVP->>IVP: Find PlanOrder by orderId

    IVP->>IVP: Check order.status == PENDING?
    Note over IVP: NO - status is already FILLED

    Note over IVP: Log INFO<br/>"Order already processed with status=FILLED, skipping"

    IVP->>KOE: Acknowledge offset
    Note over IVP: No state change<br/>No event emitted
```

## Unknown Order (Event for unrelated order)

```mermaid
sequenceDiagram
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL

    KOE->>IVP: Consume OrderExecuted<br/>{orderId: "unknown-order"}

    IVP->>DB: Lookup PlanExecution by orderId
    DB-->>IVP: NOT FOUND

    Note over IVP: Log WARN<br/>"No execution found for orderId=unknown-order"

    IVP->>KOE: Acknowledge offset
    Note over IVP: Graceful skip, no error
```

## Fallback Lookup (no executionId in event)

```mermaid
sequenceDiagram
    participant KOE as Kafka<br/>order-events
    participant IVP as IVP Command Service
    participant DB as PostgreSQL

    KOE->>IVP: Consume OrderExecuted<br/>{orderId: "abc"}<br/>Note: executionId is null (old contract)

    IVP->>IVP: executionId is null,<br/>use fallback lookup

    IVP->>DB: SELECT e FROM plan_executions e<br/>JOIN plan_orders o<br/>WHERE o.order_id = 'abc'
    DB-->>IVP: PlanExecution found via JOIN

    Note over IVP: Continue normal processing...
```

## See Also

- [ADR-002: Idempotency Strategy](../architecture/ADR-002-idempotency-strategy.md) — PENDING guard
- [ADR-006: Contract Extensions](../architecture/ADR-006-cross-domain-contract-extensions.md) — executionId field
- [ADR-004: Domain Model](../architecture/ADR-004-domain-model-design.md) — PlanOrder state machine

