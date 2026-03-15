# Sequence Diagram: Execute Plan

## Happy Path

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant KC as Kafka<br/>ivp-commands
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KO as Kafka<br/>order-commands

    SCH->>KC: Produce ExecutePlan<br/>{planId, executionDate: "2026-03-01"}
    Note over KC: key = planId<br/>header: commandType=ExecutePlan

    KC->>IVP: Consume ExecutePlan

    IVP->>DB: SELECT * FROM investment_plans<br/>WHERE plan_id = ?
    DB-->>IVP: InvestmentPlan<br/>{planId, userId, investments: [AAPL $100, GOOGL $50]}

    IVP->>DB: SELECT EXISTS FROM plan_executions<br/>WHERE plan_id = ? AND execution_date = ?
    DB-->>IVP: false (no existing execution)

    IVP->>IVP: Create PlanExecution<br/>executionId = UUID.randomUUID()<br/>status = PENDING

    loop For each investment in plan
        IVP->>IVP: Create PlanOrder<br/>orderId = UUID.randomUUID()<br/>instrument, amount, status=PENDING
    end

    IVP->>DB: INSERT INTO plan_executions<br/>INSERT INTO plan_orders (x2)
    DB-->>IVP: OK (committed)

    loop For each PlanOrder
        IVP->>KO: Produce CreateOrder<br/>{orderId, userId, instrument: "AAPL",<br/>amount: 100, direction: BUY,<br/>planId, executionId}
        Note over KO: key = orderId
    end

    IVP->>KO: Produce CreateOrder<br/>{orderId, userId, instrument: "GOOGL",<br/>amount: 50, direction: BUY,<br/>planId, executionId}

    IVP->>KC: Acknowledge offset
```

## Unknown Plan

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant KC as Kafka<br/>ivp-commands
    participant IVP as IVP Command Service
    participant DB as PostgreSQL

    SCH->>KC: Produce ExecutePlan<br/>{planId: "unknown-id", executionDate: "2026-03-01"}

    KC->>IVP: Consume ExecutePlan

    IVP->>DB: SELECT * FROM investment_plans<br/>WHERE plan_id = ?
    DB-->>IVP: NOT FOUND (empty Optional)

    IVP->>IVP: throw PlanNotFoundException<br/>"Investment plan not found: unknown-id"

    Note over IVP: Log WARN<br/>No execution created<br/>No orders sent

    IVP->>KC: Acknowledge offset (skip)
```

## Idempotent Duplicate (same plan + date)

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant KC as Kafka<br/>ivp-commands
    participant IVP as IVP Command Service
    participant DB as PostgreSQL

    SCH->>KC: Produce ExecutePlan (retry/duplicate)<br/>{planId, executionDate: "2026-03-01"}

    KC->>IVP: Consume ExecutePlan

    IVP->>DB: SELECT * FROM investment_plans<br/>WHERE plan_id = ?
    DB-->>IVP: InvestmentPlan found

    IVP->>DB: SELECT EXISTS FROM plan_executions<br/>WHERE plan_id = ? AND execution_date = ?
    DB-->>IVP: true (execution already exists)

    Note over IVP: Log INFO<br/>"Execution for plan=X date=2026-03-01<br/>already exists, skipping (idempotent)"

    IVP->>KC: Acknowledge offset
    Note over IVP: No new execution<br/>No orders sent<br/>No error
```

## Race Condition: Concurrent Duplicate (DB Constraint)

```mermaid
sequenceDiagram
    participant KC as Kafka<br/>ivp-commands
    participant IVP_A as IVP Instance A
    participant IVP_B as IVP Instance B
    participant DB as PostgreSQL

    KC->>IVP_A: Consume ExecutePlan(planId=X, date=2026-03-01)
    KC->>IVP_B: Consume ExecutePlan(planId=X, date=2026-03-01)
    Note over KC: Rebalance causes duplicate delivery

    IVP_A->>DB: EXISTS(plan_id=X, date=2026-03-01)?
    DB-->>IVP_A: false

    IVP_B->>DB: EXISTS(plan_id=X, date=2026-03-01)?
    DB-->>IVP_B: false (TOCTOU)

    IVP_A->>DB: INSERT plan_executions
    DB-->>IVP_A: OK

    IVP_B->>DB: INSERT plan_executions
    DB-->>IVP_B: DataIntegrityViolationException<br/>UNIQUE(plan_id, execution_date) violated

    Note over IVP_B: Catch exception<br/>Treat as idempotent<br/>Acknowledge offset
```

## See Also

- [ADR-002: Idempotency Strategy](../architecture/ADR-002-idempotency-strategy.md)
- [ADR-006: Contract Extensions](../architecture/ADR-006-cross-domain-contract-extensions.md) — CreateOrder fields
- [Full Flow](sequence-full-flow.md) — what happens after orders are sent

