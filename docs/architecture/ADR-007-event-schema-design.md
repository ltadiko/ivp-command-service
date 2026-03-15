# ADR-007: Event Schema Design

**Status:** Accepted  
**Date:** 2026-03-12

---

## Context

The IVP Command Service emits four event types to `ivp-events`. These are consumed by downstream services (e.g., Read Model) to build projections. Events must be self-contained, traceable, and correlatable.

## Decision

Define explicit JSON schemas for all four outbound events with rich metadata. All event types are implemented as Java 21 **records** (immutable, auto-generated `equals`/`hashCode`/`toString`) under a **sealed interface** `IvpEvent` for type-safe, exhaustive handling:

```java
public sealed interface IvpEvent
    permits PlanCreatedEvent, PlanOrderFilledEvent,
            PlanOrderRejectedEvent, PlanExecutionCompletedEvent {}

// Each event is a record implementing IvpEvent
public record PlanCreatedEvent(...) implements IvpEvent {}
public record PlanOrderFilledEvent(...) implements IvpEvent {}
public record PlanOrderRejectedEvent(...) implements IvpEvent {}
public record PlanExecutionCompletedEvent(...) implements IvpEvent {}
```

## Event Schemas

### 1. PlanCreated

Emitted after successful plan creation. Full snapshot of the plan.

```json
{
  "eventId": "uuid",
  "planId": "uuid",
  "userId": "uuid",
  "name": "Monthly Tech Portfolio",
  "investments": [
    { "instrument": "AAPL", "amount": 100.00 },
    { "instrument": "GOOGL", "amount": 50.00 }
  ],
  "executionDay": 15,
  "timestamp": "2026-03-12T10:30:00Z"
}
```

| Field        | Type     | Description                               |
|--------------|----------|-------------------------------------------|
| eventId      | UUID     | Unique event ID for deduplication         |
| planId       | UUID     | Created plan identifier                   |
| userId       | UUID     | Plan owner                                |
| name         | String   | Human-readable plan name                  |
| investments  | Array    | Instrument + amount pairs                 |
| executionDay | int      | Day of month for execution                |
| timestamp    | ISO-8601 | Event production time                     |

**Why full snapshot?** Read Model can build projection from this single event without querying IVP service.

### 2. PlanOrderFilled

Emitted when an individual order is confirmed as executed.

```json
{
  "eventId": "uuid",
  "planId": "uuid",
  "executionId": "uuid",
  "orderId": "uuid",
  "instrument": "AAPL",
  "amount": 100.00,
  "timestamp": "2026-03-12T14:05:00Z"
}
```

| Field       | Type     | Description                    |
|-------------|----------|--------------------------------|
| eventId     | UUID     | Unique event ID                |
| planId      | UUID     | Parent plan                    |
| executionId | UUID     | Parent execution               |
| orderId     | UUID     | The filled order               |
| instrument  | String   | Instrument bought              |
| amount      | Decimal  | Amount invested                |
| timestamp   | ISO-8601 | When fill was processed        |

### 3. PlanOrderRejected

Emitted when an individual order fails.

```json
{
  "eventId": "uuid",
  "planId": "uuid",
  "executionId": "uuid",
  "orderId": "uuid",
  "instrument": "GOOGL",
  "amount": 50.00,
  "reason": "insufficient liquidity",
  "timestamp": "2026-03-12T14:06:00Z"
}
```

| Field       | Type     | Description                    |
|-------------|----------|--------------------------------|
| eventId     | UUID     | Unique event ID                |
| planId      | UUID     | Parent plan                    |
| executionId | UUID     | Parent execution               |
| orderId     | UUID     | The rejected order             |
| instrument  | String   | Failed instrument              |
| amount      | Decimal  | Attempted amount               |
| reason      | String   | Failure reason from Order Domain|
| timestamp   | ISO-8601 | When rejection was processed   |

### 4. PlanExecutionCompleted

Emitted when ALL orders in an execution have a result. Summary event.

```json
{
  "eventId": "uuid",
  "planId": "uuid",
  "executionId": "uuid",
  "executionDate": "2026-03-01",
  "result": "PARTIALLY_FILLED",
  "totalOrders": 2,
  "filledOrders": 1,
  "rejectedOrders": 1,
  "timestamp": "2026-03-12T14:06:01Z"
}
```

| Field          | Type     | Description                                    |
|----------------|----------|------------------------------------------------|
| eventId        | UUID     | Unique event ID                                |
| planId         | UUID     | Parent plan                                    |
| executionId    | UUID     | Completed execution                            |
| executionDate  | Date     | The date this execution was for                |
| result         | Enum     | FULLY_FILLED / PARTIALLY_FILLED / FULLY_REJECTED |
| totalOrders    | int      | Total orders in execution                      |
| filledOrders   | int      | Count of filled orders                         |
| rejectedOrders | int      | Count of rejected orders                       |
| timestamp      | ISO-8601 | When completion was determined                 |

**Result logic:**
- `FULLY_FILLED`: filledOrders == totalOrders
- `FULLY_REJECTED`: rejectedOrders == totalOrders
- `PARTIALLY_FILLED`: 0 < filledOrders < totalOrders

## Design Principles

1. **Every event has `eventId`** — enables downstream deduplication
2. **Every event has `timestamp`** — enables ordering, debugging, audit trails
3. **Events are self-contained** — no need to call back to IVP service
4. **`planId` as Kafka key** — all events for same plan on same partition, preserving order

## Consequences

**Positive:** Rich events for autonomous downstream processing, eventId deduplication, consistent structure, summary event reduces downstream aggregation.

**Negative:** Larger payloads (acceptable at this scale), schema evolution must be managed carefully.

## References

- [ADR-003: Kafka Topic Design](ADR-003-kafka-topic-design.md)
- [ADR-006: Contract Extensions](ADR-006-cross-domain-contract-extensions.md)
- [Full Flow Diagram](../diagrams/sequence-full-flow.md)

