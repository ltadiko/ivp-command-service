# Documentation Index

## Implementation Plan

**→ [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md)** — Step-by-step build plan with phases, exact classes, method signatures, logic pseudocode, and complete test matrix (61 unit + 21 integration = 82 tests).

## Implementation Report

**→ [IMPLEMENTATION_REPORT.md](IMPLEMENTATION_REPORT.md)** — Progress tracker with completed phases, issues encountered, deviations from plan, file inventory, and lessons learned.

## Architecture Decision Records (ADRs)

| # | Title | Status | Summary |
|---|-------|--------|---------|
| [ADR-001](architecture/ADR-001-persistence-strategy.md) | Persistence Strategy | Accepted | PostgreSQL + JPA for ACID, unique constraints, Testcontainers |
| [ADR-002](architecture/ADR-002-idempotency-strategy.md) | Idempotency Strategy | Accepted | Dual-layer: DB constraints + application guards |
| [ADR-003](architecture/ADR-003-kafka-topic-design.md) | Kafka Topic Design | Accepted | 4 topics, JSON + type headers, sealed dispatch, virtual threads, partition keys |
| [ADR-004](architecture/ADR-004-domain-model-design.md) | Domain Model Design | Accepted | Rich entities, sealed interfaces, records, two aggregates, state machines |
| [ADR-005](architecture/ADR-005-error-handling-strategy.md) | Error Handling Strategy | Accepted | Pattern matching switch, retryable vs non-retryable, DLT future |
| [ADR-006](architecture/ADR-006-cross-domain-contract-extensions.md) | Cross-Domain Contract Extensions | Proposed | Correlation IDs in Order Domain contracts |
| [ADR-007](architecture/ADR-007-event-schema-design.md) | Event Schema Design | Accepted | Self-contained events with eventId + timestamp |

## Diagrams

### Sequence Diagrams

| Diagram | Description |
|---------|-------------|
| [Create Plan](diagrams/sequence-create-plan.md) | Happy path, validation failure, idempotent duplicate, race condition |
| [Execute Plan](diagrams/sequence-execute-plan.md) | Happy path, unknown plan, duplicate date, concurrent duplicate |
| [Order Executed](diagrams/sequence-order-executed.md) | Happy path (with/without completion), duplicate, unknown order, fallback lookup |
| [Order Failed](diagrams/sequence-order-failed.md) | Happy path (with/without completion), duplicate |
| [Full End-to-End](diagrams/sequence-full-flow.md) | Complete lifecycle: create -> execute -> order results -> completion |
| [Fully Filled](diagrams/sequence-fully-filled.md) | All orders succeed = FULLY_FILLED |
| [Partial Fill](diagrams/sequence-partial-fill.md) | One filled + one rejected = PARTIALLY_FILLED |
| [Fully Rejected](diagrams/sequence-fully-rejected.md) | All orders rejected = FULLY_REJECTED |

### Structural Diagrams

| Diagram | Description |
|---------|-------------|
| [State Machines](diagrams/state-machine.md) | PlanOrder, PlanExecution, InvestmentPlan state transitions |
| [Component Architecture](diagrams/component-diagram.md) | System context, data flow, internal components, ER diagram |

---

## Assignment Requirements — Traceability Matrix

A cross-reference showing where each assignment requirement is documented and covered.

### Inbound/Outbound Contracts

| Requirement | Covered In |
|---|---|
| `CreatePlan` command (userId, name, investments, executionDay) | [ADR-004](architecture/ADR-004-domain-model-design.md), [ADR-007](architecture/ADR-007-event-schema-design.md), [sequence-create-plan](diagrams/sequence-create-plan.md), [full-flow](diagrams/sequence-full-flow.md), [README](../README.md) |
| `ExecutePlan` command (planId, executionDate) | [ADR-004](architecture/ADR-004-domain-model-design.md), [sequence-execute-plan](diagrams/sequence-execute-plan.md), [full-flow](diagrams/sequence-full-flow.md), [README](../README.md) |
| `OrderExecuted` event (orderId + extended fields) | [ADR-006](architecture/ADR-006-cross-domain-contract-extensions.md), [ADR-007](architecture/ADR-007-event-schema-design.md), [sequence-order-executed](diagrams/sequence-order-executed.md), [README](../README.md) |
| `OrderFailed` event (orderId, reason + extended fields) | [ADR-006](architecture/ADR-006-cross-domain-contract-extensions.md), [ADR-007](architecture/ADR-007-event-schema-design.md), [sequence-order-failed](diagrams/sequence-order-failed.md), [README](../README.md) |
| `CreateOrder` command (userId, instrument, amount, direction + extensions) | [ADR-006](architecture/ADR-006-cross-domain-contract-extensions.md), [sequence-execute-plan](diagrams/sequence-execute-plan.md), [full-flow](diagrams/sequence-full-flow.md), [README](../README.md) |

### Outbound Event Schemas

| Requirement | Covered In |
|---|---|
| `PlanCreated` event schema | [ADR-007](architecture/ADR-007-event-schema-design.md), [sequence-create-plan](diagrams/sequence-create-plan.md) |
| `PlanOrderFilled` event schema | [ADR-007](architecture/ADR-007-event-schema-design.md), [sequence-order-executed](diagrams/sequence-order-executed.md), [partial-fill](diagrams/sequence-partial-fill.md), [fully-filled](diagrams/sequence-fully-filled.md) |
| `PlanOrderRejected` event schema | [ADR-007](architecture/ADR-007-event-schema-design.md), [sequence-order-failed](diagrams/sequence-order-failed.md), [partial-fill](diagrams/sequence-partial-fill.md), [fully-rejected](diagrams/sequence-fully-rejected.md) |
| `PlanExecutionCompleted` event schema + `ExecutionResult` enum | [ADR-007](architecture/ADR-007-event-schema-design.md), [fully-filled](diagrams/sequence-fully-filled.md), [partial-fill](diagrams/sequence-partial-fill.md), [fully-rejected](diagrams/sequence-fully-rejected.md) |

### Execution Outcomes

| Requirement | Covered In |
|---|---|
| `FULLY_FILLED` outcome | [sequence-fully-filled](diagrams/sequence-fully-filled.md), [ADR-007](architecture/ADR-007-event-schema-design.md) |
| `PARTIALLY_FILLED` outcome | [sequence-partial-fill](diagrams/sequence-partial-fill.md), [full-flow](diagrams/sequence-full-flow.md) |
| `FULLY_REJECTED` outcome | [sequence-fully-rejected](diagrams/sequence-fully-rejected.md) |

### Business Rules

| Requirement | Covered In |
|---|---|
| No duplicate execution for same date | [ADR-002](architecture/ADR-002-idempotency-strategy.md), [ADR-004](architecture/ADR-004-domain-model-design.md), [sequence-execute-plan](diagrams/sequence-execute-plan.md) (idempotent + race condition) |
| Each instrument produces independent order — failed order must not affect others | [ADR-004](architecture/ADR-004-domain-model-design.md) (Business Rules section), [sequence-partial-fill](diagrams/sequence-partial-fill.md) |
| `PlanExecutionCompleted` emitted only when ALL orders have a result | [ADR-004](architecture/ADR-004-domain-model-design.md) (Business Rules section), [sequence-order-executed](diagrams/sequence-order-executed.md) (non-last vs last order) |
| At-least-once delivery → idempotent command handling | [ADR-002](architecture/ADR-002-idempotency-strategy.md), all sequence diagrams with duplicate scenarios |
| Idempotent order result event handling | [ADR-002](architecture/ADR-002-idempotency-strategy.md), [sequence-order-executed](diagrams/sequence-order-executed.md) (duplicate), [sequence-order-failed](diagrams/sequence-order-failed.md) (duplicate) |
| Error handling for invalid/unprocessable commands | [ADR-005](architecture/ADR-005-error-handling-strategy.md), [sequence-create-plan](diagrams/sequence-create-plan.md) (validation failure) |
| Error handling for unknown planId | [ADR-005](architecture/ADR-005-error-handling-strategy.md), [sequence-execute-plan](diagrams/sequence-execute-plan.md) (unknown plan) |

### Cross-Domain Communication

| Requirement | Covered In |
|---|---|
| Contract extensions and how to request them from Order Domain team | [ADR-006](architecture/ADR-006-cross-domain-contract-extensions.md), [README](../README.md) |
| Correlation across service boundaries | [ADR-006](architecture/ADR-006-cross-domain-contract-extensions.md), [sequence-order-executed](diagrams/sequence-order-executed.md) (fallback lookup) |

### Technical & Design Decisions

| Requirement | Covered In |
|---|---|
| Persistence decisions (storage choice justification) | [ADR-001](architecture/ADR-001-persistence-strategy.md), [README](../README.md) |
| Idempotency approach | [ADR-002](architecture/ADR-002-idempotency-strategy.md), [README](../README.md) |
| Key design decisions and trade-offs | All 7 ADRs, [README](../README.md) |
| 4 Kafka topics (ivp-commands, order-commands, order-events, ivp-events) | [ADR-003](architecture/ADR-003-kafka-topic-design.md), [README](../README.md), [component-diagram](diagrams/component-diagram.md) |
| State machines | [state-machine](diagrams/state-machine.md), [ADR-004](architecture/ADR-004-domain-model-design.md) |
| Component architecture | [component-diagram](diagrams/component-diagram.md), [README](../README.md) |

### Deliverable Requirements

| Requirement | Covered In |
|---|---|
| Build, run, test instructions | [README](../README.md) |
| Testcontainers for Kafka/Storage | [README](../README.md), [ADR-001](architecture/ADR-001-persistence-strategy.md) |
| What to improve with more time | [README](../README.md) (10 items) |
| AI tools usage (tools, purposes, reflections) | [README](../README.md) (detailed section with tools table, what worked, limitations) |
| AI prompts used / conversation transcript | [README](../README.md) (Prompts & Session Transcript subsection) |
| Example flow (4-step scenario) | [README](../README.md) (Example Flow section), [full-flow](diagrams/sequence-full-flow.md) |

