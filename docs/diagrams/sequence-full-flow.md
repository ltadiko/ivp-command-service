# Sequence Diagram: Full End-to-End Flow

This diagram shows the complete lifecycle: plan creation, execution, order processing, and completion.

## Scenario: "Monthly Tech Portfolio" — AAPL $100 + GOOGL $50, AAPL fills, GOOGL rejected

```mermaid
sequenceDiagram
    participant API as API Service
    participant SCH as Scheduler
    participant KIC as Kafka<br/>ivp-commands
    participant IVP as IVP Command<br/>Service
    participant DB as PostgreSQL
    participant KOC as Kafka<br/>order-commands
    participant OD as Order Domain
    participant KOE as Kafka<br/>order-events
    participant KIE as Kafka<br/>ivp-events
    participant RM as Read Model

    Note over API,RM: ═══ PHASE 1: Plan Creation ═══

    API->>KIC: CreatePlan<br/>{userId: U1, name: "Monthly Tech",<br/>investments: [AAPL $100, GOOGL $50],<br/>executionDay: 15}

    KIC->>IVP: Consume CreatePlan
    IVP->>IVP: Validate command ✓
    IVP->>IVP: planId = UUID (P1)
    IVP->>DB: INSERT investment_plan (P1)<br/>INSERT plan_investments (AAPL, GOOGL)
    DB-->>IVP: OK

    IVP->>KIE: PlanCreated<br/>{planId: P1, name: "Monthly Tech", ...}
    KIE->>RM: PlanCreated consumed

    Note over API,RM: ═══ PHASE 2: Plan Execution ═══

    SCH->>KIC: ExecutePlan<br/>{planId: P1, executionDate: 2026-03-01}

    KIC->>IVP: Consume ExecutePlan
    IVP->>DB: Lookup plan P1
    DB-->>IVP: InvestmentPlan found
    IVP->>DB: Check execution exists for P1 + 2026-03-01
    DB-->>IVP: No existing execution

    IVP->>IVP: Create PlanExecution (E1)<br/>Create PlanOrder (O1: AAPL $100)<br/>Create PlanOrder (O2: GOOGL $50)

    IVP->>DB: INSERT plan_execution (E1)<br/>INSERT plan_orders (O1, O2)
    DB-->>IVP: OK

    IVP->>KOC: CreateOrder<br/>{orderId: O1, userId: U1,<br/>instrument: AAPL, amount: 100,<br/>direction: BUY, planId: P1, executionId: E1}

    IVP->>KOC: CreateOrder<br/>{orderId: O2, userId: U1,<br/>instrument: GOOGL, amount: 50,<br/>direction: BUY, planId: P1, executionId: E1}

    Note over API,RM: ═══ PHASE 3: Order Processing ═══

    KOC->>OD: Consume CreateOrder (O1: AAPL)
    KOC->>OD: Consume CreateOrder (O2: GOOGL)

    Note over OD: Order Domain processes orders<br/>(external, not our scope)

    OD->>KOE: OrderExecuted<br/>{orderId: O1, planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderExecuted (O1)
    IVP->>DB: Lookup execution E1
    IVP->>IVP: O1.markFilled()<br/>PENDING -> FILLED
    IVP->>DB: UPDATE O1 status=FILLED
    IVP->>KIE: PlanOrderFilled<br/>{planId: P1, orderId: O1,<br/>instrument: AAPL, amount: 100}
    IVP->>IVP: allOrdersResolved()? NO<br/>(O2 still PENDING)

    KIE->>RM: PlanOrderFilled consumed

    OD->>KOE: OrderFailed<br/>{orderId: O2, reason: "insufficient liquidity",<br/>planId: P1, executionId: E1}

    KOE->>IVP: Consume OrderFailed (O2)
    IVP->>DB: Lookup execution E1
    IVP->>IVP: O2.markRejected("insufficient liquidity")<br/>PENDING -> REJECTED
    IVP->>DB: UPDATE O2 status=REJECTED
    IVP->>KIE: PlanOrderRejected<br/>{planId: P1, orderId: O2,<br/>instrument: GOOGL, reason: "insufficient liquidity"}

    KIE->>RM: PlanOrderRejected consumed

    Note over API,RM: ═══ PHASE 4: Execution Completion ═══

    IVP->>IVP: allOrdersResolved()? YES<br/>O1=FILLED, O2=REJECTED

    IVP->>IVP: computeResult()<br/>filled=1, rejected=1<br/>result = PARTIALLY_FILLED

    IVP->>IVP: execution.complete()<br/>status: PENDING -> COMPLETED

    IVP->>DB: UPDATE execution E1<br/>status=COMPLETED, result=PARTIALLY_FILLED

    IVP->>KIE: PlanExecutionCompleted<br/>{planId: P1, executionId: E1,<br/>executionDate: 2026-03-01,<br/>result: PARTIALLY_FILLED,<br/>totalOrders: 2, filledOrders: 1,<br/>rejectedOrders: 1}

    KIE->>RM: PlanExecutionCompleted consumed
```

## Message Summary

| Step | Topic           | Message                   | Key    |
|------|-----------------|---------------------------|--------|
| 1    | ivp-commands    | CreatePlan                | userId |
| 2    | ivp-events      | PlanCreated               | planId |
| 3    | ivp-commands    | ExecutePlan               | planId |
| 4    | order-commands  | CreateOrder (AAPL)        | orderId|
| 5    | order-commands  | CreateOrder (GOOGL)       | orderId|
| 6    | order-events    | OrderExecuted (AAPL)      | orderId|
| 7    | ivp-events      | PlanOrderFilled (AAPL)    | planId |
| 8    | order-events    | OrderFailed (GOOGL)       | orderId|
| 9    | ivp-events      | PlanOrderRejected (GOOGL) | planId |
| 10   | ivp-events      | PlanExecutionCompleted    | planId |

## State Transitions

| Entity         | Before     | After            |
|----------------|------------|------------------|
| InvestmentPlan | -          | ACTIVE           |
| PlanExecution  | -          | PENDING -> COMPLETED (PARTIALLY_FILLED) |
| PlanOrder (O1) | -          | PENDING -> FILLED    |
| PlanOrder (O2) | -          | PENDING -> REJECTED  |

## See Also

- [Create Plan Flow](sequence-create-plan.md) — detailed creation logic
- [Execute Plan Flow](sequence-execute-plan.md) — detailed execution logic
- [Partial Fill Scenario](sequence-partial-fill.md) — focused on mixed results
- [Component Diagram](component-diagram.md) — system architecture

