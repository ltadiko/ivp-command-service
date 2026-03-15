# ADR-003: Kafka Topic Design

**Status:** Accepted  
**Date:** 2026-03-12

---

## Context

The IVP Command Service communicates with external services exclusively through Kafka. We need to define topic structure, partitioning, serialization, consumer config, and message routing.

## Decision

### Topic Layout

| Topic            | Direction | Owner           | Messages                                                            |
|------------------|-----------|-----------------|---------------------------------------------------------------------|
| `ivp-commands`   | Inbound   | API / Scheduler | `CreatePlan`, `ExecutePlan`                                         |
| `ivp-events`     | Outbound  | IVP Service     | `PlanCreated`, `PlanOrderFilled`, `PlanOrderRejected`, `PlanExecutionCompleted` |
| `order-commands` | Outbound  | IVP Service     | `CreateOrder`                                                       |
| `order-events`   | Inbound   | Order Domain    | `OrderExecuted`, `OrderFailed`                                      |

### Partitioning Strategy

| Topic            | Partition Key | Rationale                                                          |
|------------------|---------------|--------------------------------------------------------------------|
| `ivp-commands`   | `planId`*     | Commands for same plan on same partition, ordered per plan          |
| `ivp-events`     | `planId`      | Downstream sees all events for a plan in order                     |
| `order-commands` | `orderId`     | Each order is independent; spread load                             |
| `order-events`   | `orderId`     | Owned by Order Domain                                              |

*For `CreatePlan`, key is `userId` (planId doesn't exist yet). For `ExecutePlan`, key is `planId`.

**Why planId for ivp-events?** Ensures `PlanOrderFilled`, `PlanOrderRejected`, and `PlanExecutionCompleted` for the same plan arrive in order to downstream consumers (e.g., Read Model). Critical for state reconstruction.

### Serialization

- **Format:** JSON (Jackson `ObjectMapper` + `jackson-datatype-jsr310` for `LocalDate`/`Instant`)
- **KafkaTemplate type:** `KafkaTemplate<String, String>` — both producers and consumers use `StringSerializer`/`StringDeserializer`. Producers serialize via `ObjectMapper.writeValueAsString()`, consumers deserialize via `ObjectMapper.readValue()`. This avoids Spring Boot auto-configuration conflicts from having multiple `KafkaTemplate` types with different value serializers.
- **Type routing:** `commandType` / `eventType` Kafka header
- **Fallback:** Payload field inference (if header missing)

**Why `String`/`String` over `String`/`Object` with `JsonSerializer`?** Using `JsonSerializer` on the producer creates a `KafkaTemplate<String, Object>`, while the consumer uses `StringDeserializer` (producing `KafkaTemplate<String, String>` for test helpers). Spring Boot auto-configures a single `KafkaTemplate` bean — having conflicting types causes wiring issues. Manual `ObjectMapper` serialization keeps both sides consistent and gives full control over serialization options.

**Why JSON over Avro/Protobuf?** Simpler for this scope. In production, Avro with Confluent Schema Registry is recommended for contract evolution.

**Why type headers?** A single topic (`ivp-commands`) carries multiple message types. The header allows deserialization to the correct type without parsing the payload first.

**Why `jackson-datatype-jsr310`?** Records use `LocalDate` and `Instant` fields. This module is normally pulled in via `spring-boot-starter-web` → `spring-boot-starter-json`. Since we removed the web starter (pure Kafka service), we must add it explicitly.

### Consumer Configuration

| Setting              | Value                       | Rationale                                       |
|----------------------|-----------------------------|-------------------------------------------------|
| Consumer Group       | `ivp-command-service-group` | Single logical consumer                         |
| `auto-offset-reset`  | `earliest`                 | Process all messages from start on first deploy |
| `enable-auto-commit` | `false`                    | Manual ack, commit only after processing        |
| `ack-mode`           | `RECORD`                   | Each message acknowledged individually          |
| `concurrency`        | `1`                        | Single thread per topic, preserves ordering     |
| Virtual threads      | `spring.threads.virtual.enabled=true` | Java 21 virtual threads for Kafka listener invocation — blocking DB/Kafka I/O in handlers yields the carrier thread instead of pinning it |

**Why manual ack?** With auto-commit, offset advances on a timer. If the app crashes between commit and processing, the message is lost.

**Why concurrency=1?** Multiple consumer threads could process messages from the same partition out of order. Scale via partitions + multiple service instances.

**Why virtual threads?** Our Kafka consumers perform blocking I/O on every message (DB queries + Kafka publishes). With platform threads, each blocking call pins a carrier thread. With Java 21 virtual threads, the carrier is released during I/O, enabling better resource utilization without increasing thread pool size. Spring Boot 4 enables this with a single property — no code changes required. Note: `@Transactional` in modern Spring uses `ReentrantLock` (not `synchronized`), so no virtual thread pinning occurs.

### Producer Configuration

| Setting       | Value | Rationale                                              |
|---------------|-------|--------------------------------------------------------|
| `acks`        | `all` | Wait for all in-sync replicas to acknowledge           |
| `idempotence` | `true`| Kafka producer-level dedup (prevents network retries)  |

### Message Routing (Consumer Side)

Inbound messages are deserialized to **sealed interface** hierarchies (Java 21), then dispatched via **pattern matching `switch`** (JEP 441). The sealed type guarantees exhaustive handling — adding a new command or event type without a handler case causes a compile error.

**ivp-commands consumer:**
1. Read `commandType` header → deserialize to the correct `IvpCommand` subtype
2. Fallback: infer from payload fields (`investments` → `CreatePlanCommand`, `planId`+`executionDate` → `ExecutePlanCommand`)
3. Dispatch via pattern matching:

```java
// Sealed hierarchy: sealed interface IvpCommand permits CreatePlanCommand, ExecutePlanCommand
private void dispatch(IvpCommand command) {
    switch (command) {
        case CreatePlanCommand cmd  -> createPlanHandler.handle(cmd);
        case ExecutePlanCommand cmd -> executePlanHandler.handle(cmd);
        // No default needed — compiler enforces exhaustiveness
    }
}
```

**order-events consumer:**
1. Read `eventType` header → deserialize to the correct `OrderEvent` subtype
2. Fallback: infer from payload (`reason` field → `OrderFailedEvent`, else → `OrderExecutedEvent`)
3. Dispatch via pattern matching:

```java
// Sealed hierarchy: sealed interface OrderEvent permits OrderExecutedEvent, OrderFailedEvent
private void dispatch(OrderEvent event) {
    switch (event) {
        case OrderExecutedEvent evt -> orderEventHandler.handleOrderExecuted(evt);
        case OrderFailedEvent evt   -> orderEventHandler.handleOrderFailed(evt);
    }
}
```

### Partition Count: 3 per topic (initial, scale as needed)

## Consequences

**Positive:** Ordered per plan, idempotent producer, manual ack (no message loss), clean type-header routing.

**Negative:** Single consumer thread limits throughput, JSON lacks schema evolution guarantees, payload inference fallback is fragile.

## References

- [ADR-007: Event Schema Design](ADR-007-event-schema-design.md) — message payload schemas
- [Component Diagram](../diagrams/component-diagram.md) — topic topology visualization

