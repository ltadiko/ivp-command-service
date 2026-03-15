# ADR-006: Cross-Domain Contract Extensions

**Status:** Proposed  
**Date:** 2026-03-12

---

## Context

The Order Domain owns contracts for `CreateOrder` (command), `OrderExecuted` (event), and `OrderFailed` (event). Current schemas:

```
CreateOrder:    { userId, instrument, amount, orderDirection }
OrderExecuted:  { orderId }
OrderFailed:    { orderId, reason }
```

**Problem:** When we receive `OrderExecuted`/`OrderFailed`, we only have `orderId`. To correlate back to a plan execution, we need `planId` and `executionId`.

### Options Considered

| Option                            | Pros                              | Cons                                |
|-----------------------------------|-----------------------------------|-------------------------------------|
| Extend Order Domain contracts     | Efficient lookup, no local mapping| Cross-team coordination required    |
| Local orderId mapping (JOIN)      | No external dependency            | Extra DB query per event            |
| Encode in orderId (deterministic) | No contract change                | Fragile, limits orderId format      |

## Decision

**Primary:** Extend Order Domain contracts with `planId` and `executionId`.  
**Fallback:** Local `orderId -> (planId, executionId)` query via JOIN.

## Extended Contracts

### CreateOrder (outbound command)

```json
{
  "orderId": "uuid",
  "userId": "uuid",
  "instrument": "AAPL",
  "amount": 100.00,
  "orderDirection": "BUY",
  "planId": "uuid",
  "executionId": "uuid"
}
```

- `orderId`: We generate and include it. Order Domain uses it as identifier.
- `planId` / `executionId`: Correlation fields for pass-through.

### OrderExecuted (proposed extension)

```json
{
  "orderId": "uuid",
  "planId": "uuid",
  "executionId": "uuid"
}
```

### OrderFailed (proposed extension)

```json
{
  "orderId": "uuid",
  "reason": "insufficient liquidity",
  "planId": "uuid",
  "executionId": "uuid"
}
```

## Approach to Requesting Changes

### Step 1: Schema PR
Open a PR in shared schema repository adding optional fields. Include rationale, backward compatibility analysis, example payloads.

### Step 2: Team Discussion
- **Pass-through pattern:** Order Domain stores fields from CreateOrder, includes them in result events. Standard correlation ID pattern.
- **No business logic change** in Order Domain.
- **Optional fields:** Existing producers unaffected.

### Step 3: Backward-Compatible Rollout
1. Order Domain deploys pass-through support
2. IVP Service starts sending planId/executionId in CreateOrder
3. IVP Service checks for fields in events, falls back to orderId lookup if absent
4. After stabilization, remove fallback

## Fallback: Local Correlation

```java
@Query("SELECT e FROM PlanExecution e JOIN e.orders o WHERE o.orderId = :orderId")
Optional<PlanExecution> findByOrderId(@Param("orderId") UUID orderId);
```

Works because we store orderId in PlanOrder records. Trade-off: additional JOIN query per event.

## Implementation

```java
private PlanExecution findExecution(UUID orderId, UUID executionId) {
    if (executionId != null) {
        return executionRepository.findById(executionId)
            .orElseGet(() -> executionRepository.findByOrderId(orderId).orElse(null));
    }
    return executionRepository.findByOrderId(orderId).orElse(null);
}
```

## Consequences

**Positive:** O(1) lookup with executionId, standard correlation pattern, backward compatible, fallback for autonomy.

**Negative:** Cross-team coordination, transition period complexity, Order Domain stores extra fields.

## References

- [ADR-003: Kafka Topic Design](ADR-003-kafka-topic-design.md)
- [ADR-007: Event Schema Design](ADR-007-event-schema-design.md)

