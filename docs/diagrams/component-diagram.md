# Component Architecture Diagram

## System Context

```mermaid
C4Context
    title IVP Command Service - System Context

    Person(user, "User", "Investor managing plans")
    
    System(api, "API Service", "REST API gateway")
    System(scheduler, "Scheduler", "Cron-based execution trigger")
    System_Boundary(ivp_boundary, "IVP Command Service") {
        System(ivp, "IVP Command Service", "Plan lifecycle management")
    }
    System(order, "Order Domain", "Order execution engine")
    System(readmodel, "Read Model", "Query-side projections")
    
    Rel(user, api, "Creates plans via REST")
    Rel(api, ivp, "CreatePlan", "Kafka: ivp-commands")
    Rel(scheduler, ivp, "ExecutePlan", "Kafka: ivp-commands")
    Rel(ivp, order, "CreateOrder", "Kafka: order-commands")
    Rel(order, ivp, "OrderExecuted/Failed", "Kafka: order-events")
    Rel(ivp, readmodel, "IVP Events", "Kafka: ivp-events")
```

## Data Flow Diagram

```mermaid
flowchart TB
    subgraph External Services
        API[API Service]
        SCH[Scheduler]
        OD[Order Domain]
        RM[Read Model]
    end

    subgraph "Kafka Cluster"
        IC[ivp-commands]
        IE[ivp-events]
        OC[order-commands]
        OE[order-events]
    end

    subgraph "IVP Command Service"
        subgraph "Kafka Consumers"
            ICC[IvpCommandConsumer]
            OEC[OrderEventConsumer]
        end

        subgraph "Command Handlers"
            CPH[CreatePlanCommandHandler]
            EPH[ExecutePlanCommandHandler]
            OEH[OrderEventHandler]
        end

        subgraph "Domain Model"
            IP[InvestmentPlan]
            PE[PlanExecution]
            PO[PlanOrder]
        end

        subgraph "Kafka Producers"
            OCP[OrderCommandProducer]
            IEP[IvpEventProducer]
        end

        DB[(PostgreSQL)]
    end

    API -->|CreatePlan| IC
    SCH -->|ExecutePlan| IC
    
    IC --> ICC
    ICC -->|route by type| CPH
    ICC -->|route by type| EPH

    OE --> OEC
    OEC -->|route by type| OEH

    CPH --> IP
    EPH --> IP
    EPH --> PE
    OEH --> PE
    OEH --> PO

    IP --> DB
    PE --> DB
    PO --> DB

    EPH --> OCP
    OCP --> OC
    OC --> OD

    OD --> OE

    CPH --> IEP
    OEH --> IEP
    IEP --> IE
    IE --> RM
```

## Internal Component Detail

```mermaid
flowchart LR
    subgraph "IVP Command Service - Internal Architecture"
        
        subgraph "Inbound Layer"
            C1[IvpCommandConsumer<br/>@KafkaListener<br/>topic: ivp-commands]
            C2[OrderEventConsumer<br/>@KafkaListener<br/>topic: order-events]
        end
        
        subgraph "Handler Layer"
            H1[CreatePlanCommandHandler<br/>@Service @Transactional]
            H2[ExecutePlanCommandHandler<br/>@Service @Transactional]
            H3[OrderEventHandler<br/>@Service @Transactional]
        end
        
        subgraph "Domain Layer"
            D1[InvestmentPlan<br/>@Entity - Aggregate Root]
            D2[PlanExecution<br/>@Entity - Aggregate Root]
            D3[PlanOrder<br/>@Entity]
            D4[PlanInvestment<br/>@Embeddable - Value Object]
        end
        
        subgraph "Repository Layer"
            R1[InvestmentPlanRepository<br/>JpaRepository]
            R2[PlanExecutionRepository<br/>JpaRepository + custom queries]
        end
        
        subgraph "Outbound Layer"
            P1[OrderCommandProducer<br/>topic: order-commands]
            P2[IvpEventProducer<br/>topic: ivp-events]
        end
        
        C1 --> H1
        C1 --> H2
        C2 --> H3
        
        H1 --> D1
        H1 --> D4
        H2 --> D1
        H2 --> D2
        H2 --> D3
        H3 --> D2
        H3 --> D3
        
        D1 --> R1
        D2 --> R2
        D3 --> R2
        
        H2 --> P1
        H1 --> P2
        H3 --> P2
    end
```

## Kafka Topic Topology

```mermaid
flowchart LR
    subgraph "Inbound Topics"
        T1["ivp-commands<br/>partitions: 3<br/>key: userId/planId"]
        T4["order-events<br/>partitions: 3<br/>key: orderId"]
    end

    subgraph "IVP Command Service"
        SVC[Consumer Group:<br/>ivp-command-service-group]
    end

    subgraph "Outbound Topics"
        T2["ivp-events<br/>partitions: 3<br/>key: planId"]
        T3["order-commands<br/>partitions: 3<br/>key: orderId"]
    end

    T1 -->|CreatePlan<br/>ExecutePlan| SVC
    T4 -->|OrderExecuted<br/>OrderFailed| SVC
    SVC -->|PlanCreated<br/>PlanOrderFilled<br/>PlanOrderRejected<br/>PlanExecutionCompleted| T2
    SVC -->|CreateOrder| T3
```

## Database Schema

```mermaid
erDiagram
    investment_plans {
        UUID plan_id PK
        UUID user_id
        VARCHAR name
        INT execution_day
        VARCHAR status
        TIMESTAMP created_at
        BIGINT version
    }

    plan_investments {
        UUID plan_id FK
        VARCHAR instrument
        DECIMAL amount
    }

    plan_executions {
        UUID execution_id PK
        UUID plan_id
        DATE execution_date
        VARCHAR status
        VARCHAR result
    }

    plan_orders {
        UUID order_id PK
        UUID execution_id FK
        VARCHAR instrument
        DECIMAL amount
        VARCHAR status
        TEXT failure_reason
    }

    investment_plans ||--o{ plan_investments : "has"
    investment_plans ||--o{ plan_executions : "referenced by"
    plan_executions ||--o{ plan_orders : "contains"
```

## See Also

- [ADR-001: Persistence](../architecture/ADR-001-persistence-strategy.md) — database schema
- [ADR-003: Kafka Topics](../architecture/ADR-003-kafka-topic-design.md) — topic configuration
- [ADR-004: Domain Model](../architecture/ADR-004-domain-model-design.md) — aggregate design
- [Full Flow](sequence-full-flow.md) — end-to-end message flow

