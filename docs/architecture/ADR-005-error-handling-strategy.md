# ADR-005: Error Handling Strategy

**Status:** Accepted  
**Date:** 2026-03-12

---

## Context

The IVP Command Service consumes messages from Kafka. Various failures can occur: invalid payloads, references to non-existent entities, deserialization failures, transient infrastructure failures, and Kafka publish failures. Each category needs a different handling strategy.

## Decision

Classify errors into **retryable** and **non-retryable**, with appropriate behavior for each.

## Error Categories

### 1. Validation Errors (Non-Retryable)

**When:** CreatePlan with empty investments, invalid executionDay, blank name, null userId.

**Behavior:**
- Throw `InvalidCommandException`
- Log at WARN level with full command details
- Skip the message (acknowledge offset, do not retry)
- No event emitted

**Rationale:** Retrying an invalid command will never succeed. The API Service should validate before publishing.

### 2. Entity Not Found (Non-Retryable)

**When:** ExecutePlan with unknown planId, order event with unknown orderId.

**Unknown planId:** Throw `PlanNotFoundException`, log WARN, skip.

**Unknown orderId:** Log WARN "No execution found for orderId={}", skip gracefully. The Order Domain may have processed an order not initiated by us.

### 3. Deserialization Errors (Non-Retryable)

**When:** Malformed JSON, missing required fields, unknown commandType.

**Behavior:** Catch in `@KafkaListener`, log ERROR with full payload, skip. Future: route to DLT.

### 4. Duplicate / Idempotent (Non-Error)

**When:** Duplicate CreatePlan, ExecutePlan for same date, duplicate order event.

**Behavior:** Log INFO "Already processed (idempotent), skipping". No event emitted.

### 5. Database Constraint Violations (Non-Retryable, Idempotent)

**When:** Race condition causes `DataIntegrityViolationException` on unique constraint.

**Behavior:** Catch, log INFO, treat as idempotent duplicate.

### 6. Transient Infrastructure Failures (Retryable)

**When:** DB connection timeout, Kafka broker unavailable.

**Behavior:** Exception propagates to Spring Kafka. Container error handler retries (3x, 1s backoff). After max retries: route to DLT (future).

### 7. Kafka Publish Failures (Retryable)

**When:** Failure to send CreateOrder, PlanCreated, etc.

**Behavior:** Exception propagates, message not acknowledged, will be redelivered. Future: Transactional Outbox pattern eliminates this failure mode.

## Error Flow

Exception handling in consumers uses Java 21 **pattern matching for `switch`** (JEP 441) for cleaner, exhaustive error classification:

```java
// In consumer catch block — pattern matching on exception type
catch (Exception e) {
    switch (e) {
        case InvalidCommandException ice   -> log.warn("Invalid command, skipping: {}", ice.getMessage());
        case PlanNotFoundException pnfe    -> log.warn("Plan not found, skipping: {}", pnfe.getMessage());
        case DuplicateExecutionException d -> log.info("Duplicate execution (idempotent): {}", d.getMessage());
        case DataIntegrityViolationException dive -> log.info("DB constraint (idempotent): {}", dive.getMessage());
        default -> log.error("Unexpected error processing message: {}", record.value(), e);
    }
}
```

**Conceptual flow:**

```
Message received from Kafka
  |
  +-- Deserialization fails? --> LOG ERROR, skip
  |
  +-- Route to handler (via sealed interface pattern matching)
  |     |
  |     +-- Validation fails? --> LOG WARN, InvalidCommandException, skip
  |     +-- Entity not found? --> LOG WARN, skip
  |     +-- Duplicate detected? --> LOG INFO, return (idempotent)
  |     +-- DB constraint violation? --> LOG INFO, idempotent
  |     +-- Transient failure? --> propagate, Spring Kafka retry
  |     +-- Success --> process, emit events, ack
  |
  +-- Consumer catch-all (pattern matching switch) --> classify and handle
```

## Dead Letter Topic Strategy (Future)

| Source Topic   | DLT Name           | Content                              |
|----------------|--------------------|--------------------------------------|
| ivp-commands   | ivp-commands.DLT   | Unparseable commands, repeated fails |
| order-events   | order-events.DLT   | Unparseable events, repeated fails   |

DLT records include: original payload, error message, stack trace, timestamp, retry count.

## Consequences

**Positive:** Poison pills cannot block processing. Clear retryable vs non-retryable separation. Idempotent duplicates are not errors. Detailed logging.

**Negative:** Non-retryable messages silently dropped (mitigated by logging, DLT in future). No alerting yet.

## References

- [ADR-002: Idempotency Strategy](ADR-002-idempotency-strategy.md)
- [ADR-003: Kafka Topic Design](ADR-003-kafka-topic-design.md)

