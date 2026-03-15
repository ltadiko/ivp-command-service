# Sequence Diagram: Create Plan

## Happy Path

```mermaid
sequenceDiagram
    participant API as API Service
    participant KC as Kafka<br/>ivp-commands
    participant IVP as IVP Command Service
    participant DB as PostgreSQL
    participant KE as Kafka<br/>ivp-events

    API->>KC: Produce CreatePlan<br/>{userId, name, investments[], executionDay, idempotencyKey}
    Note over KC: key = userId<br/>header: commandType=CreatePlan

    KC->>IVP: Consume CreatePlan
    
    IVP->>IVP: Validate command<br/>(name not blank, investments not empty,<br/>executionDay 1-28, userId not null)
    
    IVP->>IVP: Resolve planId<br/>idempotencyKey present?<br/>YES: UUID.nameUUIDFromBytes(key)<br/>NO: UUID.randomUUID()
    
    IVP->>DB: SELECT EXISTS(plan_id = ?)
    DB-->>IVP: false (not exists)
    
    IVP->>IVP: Create InvestmentPlan entity<br/>with PlanInvestment value objects
    
    IVP->>DB: INSERT INTO investment_plans<br/>INSERT INTO plan_investments
    DB-->>IVP: OK (committed)
    
    IVP->>KE: Produce PlanCreated<br/>{eventId, planId, userId, name,<br/>investments[], executionDay, timestamp}
    Note over KE: key = planId
    
    IVP->>KC: Acknowledge offset
```

## Validation Failure

```mermaid
sequenceDiagram
    participant API as API Service
    participant KC as Kafka<br/>ivp-commands
    participant IVP as IVP Command Service

    API->>KC: Produce CreatePlan<br/>{userId, name: "", investments: [], executionDay: 30}

    KC->>IVP: Consume CreatePlan

    IVP->>IVP: Validate command

    alt Empty investments
        IVP->>IVP: throw InvalidCommandException<br/>"Investments must not be empty"
    else Blank name
        IVP->>IVP: throw InvalidCommandException<br/>"Plan name must not be blank"
    else Invalid executionDay
        IVP->>IVP: throw InvalidCommandException<br/>"Execution day must be between 1 and 28"
    else Null userId
        IVP->>IVP: throw InvalidCommandException<br/>"userId must not be null"
    end

    Note over IVP: Log WARN with error details
    IVP->>KC: Acknowledge offset (skip message)
    Note over IVP: No event emitted<br/>No DB write
```

## Idempotent Duplicate (with idempotencyKey)

```mermaid
sequenceDiagram
    participant API as API Service
    participant KC as Kafka<br/>ivp-commands
    participant IVP as IVP Command Service
    participant DB as PostgreSQL

    API->>KC: Produce CreatePlan (retry/duplicate)<br/>{..., idempotencyKey: "req-123"}
    Note over KC: Same idempotencyKey as before

    KC->>IVP: Consume CreatePlan

    IVP->>IVP: Validate command (passes)
    
    IVP->>IVP: planId = UUID.nameUUIDFromBytes("req-123")<br/>Always produces same UUID

    IVP->>DB: SELECT EXISTS(plan_id = ?)
    DB-->>IVP: true (already exists)

    Note over IVP: Log INFO<br/>"Plan already exists (idempotent), skipping"
    
    IVP->>KC: Acknowledge offset
    Note over IVP: No event emitted<br/>No DB write<br/>No error
```

## Idempotent Duplicate (race condition - DB constraint)

```mermaid
sequenceDiagram
    participant KC as Kafka<br/>ivp-commands
    participant IVP_A as IVP Instance A
    participant IVP_B as IVP Instance B
    participant DB as PostgreSQL

    KC->>IVP_A: Consume CreatePlan (same key)
    KC->>IVP_B: Consume CreatePlan (same key, rebalance)

    IVP_A->>DB: SELECT EXISTS(plan_id = ?)
    DB-->>IVP_A: false
    
    IVP_B->>DB: SELECT EXISTS(plan_id = ?)
    DB-->>IVP_B: false (TOCTOU window)

    IVP_A->>DB: INSERT INTO investment_plans
    DB-->>IVP_A: OK

    IVP_B->>DB: INSERT INTO investment_plans
    DB-->>IVP_B: DataIntegrityViolationException<br/>(PK constraint violated)

    Note over IVP_B: Catch exception<br/>Log INFO "Idempotent duplicate"<br/>Acknowledge offset
```

## See Also

- [ADR-002: Idempotency Strategy](../architecture/ADR-002-idempotency-strategy.md) — idempotency mechanisms
- [ADR-005: Error Handling](../architecture/ADR-005-error-handling-strategy.md) — validation error handling
- [Full Flow](sequence-full-flow.md) — end-to-end lifecycle

