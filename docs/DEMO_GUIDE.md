# IVP Command Service — Live Demo Guide

## Prerequisites

### Option A: Run Everything in Docker (Recommended for demo)

```bash
# Build and start all services (PostgreSQL + Kafka + Kafka UI + IVP App)
docker compose up --build -d

# Follow the application logs
docker compose logs -f ivp-command-service
```

| Service | URL / Port |
|---------|-----------|
| IVP Command Service | Container-only (no REST — pure Kafka) |
| PostgreSQL | `localhost:5432` |
| Kafka | `localhost:9092` |
| **Kafka UI** | [http://localhost:8090](http://localhost:8090) |

### Option B: Local Dev (app outside Docker)

```bash
# 1. Start infrastructure only (PostgreSQL + Kafka + Kafka UI)
docker compose up -d postgres kafka kafka-ui

# 2. Wait for Kafka to be healthy
docker compose ps   # kafka should show "healthy"

# 3. Start the IVP Command Service locally
./mvnw spring-boot:run
```

**Kafka UI:** Open [http://localhost:8090](http://localhost:8090) in your browser.

---

## Demo Flow Overview

```
Step 1: CreatePlan       → ivp-commands  → PlanCreated on ivp-events
Step 2: ExecutePlan      → ivp-commands  → 2× CreateOrder on order-commands
Step 3: OrderExecuted    → order-events  → PlanOrderFilled on ivp-events
Step 4: OrderFailed      → order-events  → PlanOrderRejected + PlanExecutionCompleted on ivp-events
Step 5: Duplicate checks → verify idempotency
```

---

## Step 1: Create an Investment Plan

**Topic:** `ivp-commands`

In Kafka UI → Topics → `ivp-commands` → Produce Message:

| Field | Value |
|-------|-------|
| **Key** | `user-001` |
| **Header** | Name: `commandType`, Value: `CreatePlan` |
| **Value** | _(see below)_ |

```json
{
  "userId": "550e8400-e29b-41d4-a716-446655440001",
  "name": "Monthly Tech Portfolio",
  "investments": [
    { "instrument": "AAPL", "amount": 100.00 },
    { "instrument": "GOOGL", "amount": 50.00 }
  ],
  "executionDay": 15,
  "idempotencyKey": "demo-plan-001"
}
```

**✅ Verify:** Go to Topics → `ivp-events` → Messages.
You should see a `PlanCreated` event with:
- `planId` (UUID — **copy this for Step 2**)
- `userId`, `name`, `investments`, `executionDay`

**📋 Note the `planId` from the PlanCreated event — you'll need it for Step 2.**

---

## Step 2: Execute the Plan

**Topic:** `ivp-commands`

| Field | Value |
|-------|-------|
| **Key** | `<planId from Step 1>` |
| **Header** | Name: `commandType`, Value: `ExecutePlan` |
| **Value** | _(see below — replace planId)_ |

```json
{
  "planId": "<PASTE-PLAN-ID-HERE>",
  "executionDate": "2026-03-15"
}
```

**✅ Verify:** Go to Topics → `order-commands` → Messages.
You should see **2 CreateOrder** messages:
- One for AAPL (€100.00)
- One for GOOGL (€50.00)

Each contains: `orderId`, `userId`, `instrument`, `amount`, `orderDirection: "BUY"`, `planId`, `executionId`.

**📋 Note both `orderId` values and the `executionId` — you'll need them for Steps 3 & 4.**

---

## Step 3: Simulate Order Executed (AAPL fills)

**Topic:** `order-events`

| Field | Value |
|-------|-------|
| **Key** | `<orderId for AAPL>` |
| **Header** | Name: `eventType`, Value: `OrderExecuted` |
| **Value** | _(see below — replace IDs)_ |

```json
{
  "orderId": "<PASTE-AAPL-ORDER-ID>",
  "planId": "<PASTE-PLAN-ID>",
  "executionId": "<PASTE-EXECUTION-ID>"
}
```

**✅ Verify:** Go to Topics → `ivp-events` → Messages.
You should see a `PlanOrderFilled` event with:
- `orderId` (AAPL order)
- `instrument: "AAPL"`, `amount: 100.00`

No `PlanExecutionCompleted` yet — GOOGL order is still pending.

---

## Step 4: Simulate Order Failed (GOOGL rejected)

**Topic:** `order-events`

| Field | Value |
|-------|-------|
| **Key** | `<orderId for GOOGL>` |
| **Header** | Name: `eventType`, Value: `OrderFailed` |
| **Value** | _(see below — replace IDs)_ |

```json
{
  "orderId": "<PASTE-GOOGL-ORDER-ID>",
  "reason": "insufficient liquidity",
  "planId": "<PASTE-PLAN-ID>",
  "executionId": "<PASTE-EXECUTION-ID>"
}
```

**✅ Verify:** Go to Topics → `ivp-events` → Messages.
You should see **two new events**:

1. **PlanOrderRejected** — `instrument: "GOOGL"`, `reason: "insufficient liquidity"`
2. **PlanExecutionCompleted** — `result: "PARTIALLY_FILLED"`, `totalOrders: 2`, `filledOrders: 1`, `rejectedOrders: 1`

🎉 **The full lifecycle is complete!**

---

## Step 5: Demonstrate Idempotency

### 5a. Duplicate CreatePlan (same idempotencyKey)

Publish the **exact same CreatePlan message** from Step 1 again.

**✅ Verify:**
- Check application logs: `Plan xxx already exists, skipping (idempotent)`
- No new `PlanCreated` event on `ivp-events`
- Database still has exactly 1 plan

### 5b. Duplicate ExecutePlan (same date)

Publish the **exact same ExecutePlan message** from Step 2 again.

**✅ Verify:**
- Check application logs: `Execution already exists for plan=xxx date=2026-03-15, skipping (idempotent)`
- No new `CreateOrder` commands on `order-commands`

### 5c. Duplicate OrderExecuted

Publish the **exact same OrderExecuted message** from Step 3 again.

**✅ Verify:**
- Check application logs: `Order xxx already processed (status=FILLED), skipping`
- No new `PlanOrderFilled` event on `ivp-events`

---

## Step 6: Error Handling Demo

### 6a. Invalid Plan — Empty Investments

**Topic:** `ivp-commands` | **Header:** `commandType: CreatePlan`

```json
{
  "userId": "550e8400-e29b-41d4-a716-446655440099",
  "name": "Bad Plan",
  "investments": [],
  "executionDay": 15
}
```

**✅ Verify:** Check application logs: `Invalid command, skipping: Investments must not be empty`

### 6b. Invalid Execution Day (> 28)

**Topic:** `ivp-commands` | **Header:** `commandType: CreatePlan`

```json
{
  "userId": "550e8400-e29b-41d4-a716-446655440099",
  "name": "Bad Plan",
  "investments": [{ "instrument": "AAPL", "amount": 100.00 }],
  "executionDay": 31
}
```

**✅ Verify:** Check application logs: `Invalid command, skipping: Execution day must be between 1 and 28`

### 6c. Execute Unknown Plan

**Topic:** `ivp-commands` | **Header:** `commandType: ExecutePlan`

```json
{
  "planId": "00000000-0000-0000-0000-000000000000",
  "executionDate": "2026-04-01"
}
```

**✅ Verify:** Check application logs: `Plan not found, skipping: Plan not found: 00000000-...`

---

## All Outcomes Demo

### Fully Filled (all orders succeed)

After creating & executing a plan, send `OrderExecuted` for **every** order.

**Expected:** `PlanExecutionCompleted` with `result: "FULLY_FILLED"`

### Fully Rejected (all orders fail)

After creating & executing a plan, send `OrderFailed` for **every** order.

**Expected:** `PlanExecutionCompleted` with `result: "FULLY_REJECTED"`

### Partially Filled (mix of success and failure)

After creating & executing a plan, send `OrderExecuted` for some and `OrderFailed` for others.

**Expected:** `PlanExecutionCompleted` with `result: "PARTIALLY_FILLED"`

---

## Kafka UI Features to Highlight During Demo

| Feature | Where | What to Show |
|---------|-------|-------------|
| **Topic List** | Topics page | 4 topics: `ivp-commands`, `ivp-events`, `order-commands`, `order-events` |
| **Message Browser** | Topic → Messages | Headers, keys, JSON values, timestamps |
| **Produce Message** | Topic → Produce | Publishing commands/events with headers |
| **Consumer Groups** | Consumer Groups page | `ivp-command-service-group` — lag, assigned partitions |
| **Topic Config** | Topic → Settings | Partitions (3), replication factor |

---

## Quick Reference — Topic Flow

```
ivp-commands (IN)          order-commands (OUT)       order-events (IN)          ivp-events (OUT)
─────────────────          ────────────────────       ─────────────────          ────────────────
CreatePlan          →                                                     →     PlanCreated
ExecutePlan         →      CreateOrder (×N)
                                                      OrderExecuted       →     PlanOrderFilled
                                                      OrderFailed         →     PlanOrderRejected
                                                      (last order)        →     PlanExecutionCompleted
```

---

## Teardown

```bash
# Stop everything
docker compose down

# Stop and remove data volumes (fresh start)
docker compose down -v

# Rebuild after code changes
docker compose up --build -d
```

