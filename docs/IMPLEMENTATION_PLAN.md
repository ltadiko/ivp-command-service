# Implementation Plan

Detailed step-by-step implementation plan for the IVP Command Processing Service.  
Each phase contains the exact classes to create, method signatures, logic details, and tests.

**Implementation order follows the dependency chain:**  
Phase 0 (Project Setup) → Phase 1 (Domain Model) → Phase 2 (Kafka Infrastructure) → Phase 3 (Command Handlers) → Phase 4 (Event Handlers) → Phase 5 (Integration Tests)

---

## Phase 0: Project Setup & Dependencies

### 0.1 Update `pom.xml`

**What:** Remove web dependencies (this is a pure Kafka service — no REST endpoints), add Kafka, PostgreSQL, Testcontainers Kafka, Awaitility.

**Remove these dependencies:**

```xml
<!-- REMOVE: No REST endpoints — pure Kafka service -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-webmvc</artifactId>
</dependency>

<!-- REMOVE: No web layer to test -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-webmvc-test</artifactId>
    <scope>test</scope>
</dependency>
```

**Why remove webmvc?** This service has no REST controllers — all communication is through Kafka. Including `spring-boot-starter-webmvc` starts an embedded Tomcat server on port 8080 for no reason, wastes resources, and opens an unnecessary network port. Without it, the application runs as a non-web process kept alive by `@KafkaListener` threads.

**Add these dependencies:**

```xml
<!-- Kafka -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>

<!-- PostgreSQL driver -->
<dependency>
    <groupId>org.postgresql</groupId>
    <artifactId>postgresql</artifactId>
    <scope>runtime</scope>
</dependency>

<!-- Testcontainers: PostgreSQL -->
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>postgresql</artifactId>
    <scope>test</scope>
</dependency>

<!-- Testcontainers: Kafka -->
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>kafka</artifactId>
    <scope>test</scope>
</dependency>

<!-- Spring Kafka Test -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka-test</artifactId>
    <scope>test</scope>
</dependency>

<!-- Awaitility for async test assertions -->
<dependency>
    <groupId>org.awaitility</groupId>
    <artifactId>awaitility</artifactId>
    <scope>test</scope>
</dependency>

<!-- Jackson JSR-310 (Java 8 Date/Time) — required for LocalDate/Instant serialization.
     Normally pulled in via spring-boot-starter-web → spring-boot-starter-json.
     Since we removed webmvc, we must add it explicitly. -->
<dependency>
    <groupId>com.fasterxml.jackson.datatype</groupId>
    <artifactId>jackson-datatype-jsr310</artifactId>
</dependency>
```

**Keep (already present):**
- `spring-boot-starter-data-jpa` — JPA + Hibernate + HikariCP (also transitively brings `spring-boot-starter`)
- `lombok` — for JPA entities only (DTOs use Java 21 records)
- `spring-boot-testcontainers` — `@ServiceConnection` support
- `testcontainers-junit-jupiter` — JUnit 5 lifecycle
- `spring-boot-starter-data-jpa-test` — `@DataJpaTest` support

### 0.2 Configure `application.properties`

**File:** `src/main/resources/application.properties`

```properties
spring.application.name=ivp-command-service

# Non-web application — pure Kafka service, no embedded server
# App stays alive via @KafkaListener threads
spring.main.web-application-type=none

# Virtual Threads (Java 21 / Spring Boot 4)
spring.threads.virtual.enabled=true

# Datasource (local dev defaults — matches docker-compose.yml)
spring.datasource.url=jdbc:postgresql://localhost:5432/ivp
spring.datasource.username=ivp
spring.datasource.password=ivp

# JPA / Hibernate
spring.jpa.hibernate.ddl-auto=update
spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect
spring.jpa.open-in-view=false

# Kafka (local dev default — matches docker-compose.yml)
spring.kafka.bootstrap-servers=localhost:9092

# Kafka Consumer
spring.kafka.consumer.group-id=ivp-command-service-group
spring.kafka.consumer.auto-offset-reset=earliest
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.StringDeserializer

# Kafka Producer
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.acks=all
spring.kafka.producer.properties.enable.idempotence=true

# Kafka Listener
spring.kafka.listener.ack-mode=record

# Topic names (externalized)
app.kafka.topics.ivp-commands=ivp-commands
app.kafka.topics.ivp-events=ivp-events
app.kafka.topics.order-commands=order-commands
app.kafka.topics.order-events=order-events

# Jackson
spring.jackson.serialization.write-dates-as-timestamps=false
```

**Notes:**
- `spring.main.web-application-type=none` — explicitly disables web server. Without `spring-boot-starter-webmvc`, Spring Boot auto-detects this, but being explicit prevents confusion if someone adds a web starter later.
- `spring.datasource.*` and `spring.kafka.bootstrap-servers` — local dev defaults matching `docker-compose.yml`. Overridden in tests by Testcontainers `@ServiceConnection`.

### 0.3 Create `KafkaTopicConfig.java`

**File:** `src/main/java/com/fintech/ivpcommandservice/config/KafkaTopicConfig.java`

**What:** Declare topic beans using `NewTopic` so they auto-create in dev/test.

```java
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic ivpCommandsTopic() {
        return TopicBuilder.name("ivp-commands").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic ivpEventsTopic() {
        return TopicBuilder.name("ivp-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic orderCommandsTopic() {
        return TopicBuilder.name("order-commands").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name("order-events").partitions(3).replicas(1).build();
    }
}
```

**Startup behavior:** `NewTopic` beans are processed by `KafkaAdmin` which attempts to create topics on startup. If the Kafka broker is not reachable, `KafkaAdmin` logs a warning but does **not** prevent the application from starting. The `@KafkaListener` consumers will retry broker connections independently. This means `mvn spring-boot:run` without Kafka will start the app but consumers will log connection errors until Kafka is available.

### 0.4 Create `docker-compose.yml` for Local Development

**File:** `docker-compose.yml` (project root)

**What:** Provides PostgreSQL and Kafka (KRaft mode, no ZooKeeper) for local development.

```yaml
services:
  postgres:
    image: postgres:17-alpine
    ports:
      - "5432:5432"
    environment:
      POSTGRES_DB: ivp
      POSTGRES_USER: ivp
      POSTGRES_PASSWORD: ivp
    volumes:
      - pgdata:/var/lib/postgresql/data

  kafka:
    image: confluentinc/cp-kafka:7.9.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093,EXTERNAL://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:29093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      CLUSTER_ID: "ivp-local-cluster-001"

volumes:
  pgdata:
```

**Local development workflow:**
```bash
# Start infrastructure
docker compose up -d

# Run the application
./mvnw spring-boot:run

# Stop infrastructure
docker compose down
```

**Why KRaft mode?** Kafka 3.3+ supports KRaft (no ZooKeeper dependency). Simpler single-container setup for local dev. Production Kafka clusters should use multi-node KRaft.

**Why not needed for tests?** Integration tests use Testcontainers (`@ServiceConnection`) which spins up ephemeral PostgreSQL and Kafka containers automatically. The `docker-compose.yml` is only for local manual testing.

### Tests for Phase 0

None — this is infrastructure setup validated when Phase 1+ tests run.

---

## Phase 1: Domain Model (Entities, Enums, Value Objects, Repositories)

### 1.1 Enums

**Files to create** (all under `domain/model/`):

| File                  | Values                                        |
|-----------------------|-----------------------------------------------|
| `PlanStatus.java`     | `ACTIVE`                                      |
| `ExecutionStatus.java`| `PENDING`, `COMPLETED`                        |
| `OrderStatus.java`    | `PENDING`, `FILLED`, `REJECTED`               |
| `ExecutionResult.java`| `FULLY_FILLED`, `PARTIALLY_FILLED`, `FULLY_REJECTED` |

**Implementation:** Simple Java enums. No logic.

### 1.2 `PlanInvestment.java` — Value Object

**File:** `domain/model/PlanInvestment.java`

**Type:** `@Embeddable` class (used in `@ElementCollection` on InvestmentPlan)

**Fields:**
- `instrument`: `String` (column VARCHAR(50), NOT NULL)
- `amount`: `BigDecimal` (column DECIMAL(19,4), NOT NULL)

**Constructor validation:**
- `instrument` must not be null/blank → throw `InvalidCommandException`
- `amount` must be non-null and `> 0` → throw `InvalidCommandException`

**Lombok:** `@Getter`, `@NoArgsConstructor(access = PROTECTED)` (JPA needs no-arg), `@EqualsAndHashCode`

### 1.3 `InvestmentPlan.java` — Aggregate Root

**File:** `domain/model/InvestmentPlan.java`

**Type:** `@Entity`, `@Table(name = "investment_plans")`

**Fields:**
| Field        | Type                     | Annotation                                         |
|--------------|--------------------------|-----------------------------------------------------|
| `planId`     | `UUID`                   | `@Id`, no auto-generation (we set it)               |
| `userId`     | `UUID`                   | `@Column(nullable=false)`                           |
| `name`       | `String`                 | `@Column(nullable=false)`                           |
| `executionDay` | `int`                  | `@Column(nullable=false)`                           |
| `status`     | `PlanStatus`             | `@Enumerated(STRING)`, `@Column(nullable=false)`    |
| `createdAt`  | `Instant`                | `@Column(nullable=false)`                           |
| `version`    | `Long`                   | `@Version`                                          |
| `investments`| `List<PlanInvestment>`   | `@ElementCollection`, `@CollectionTable(name="plan_investments", joinColumns=@JoinColumn(name="plan_id"))` |

**Static factory method:**
```java
public static InvestmentPlan create(UUID planId, UUID userId, String name,
                                     List<PlanInvestment> investments, int executionDay) {
    // Validate:
    //   userId != null
    //   name != null && !name.isBlank()
    //   investments != null && !investments.isEmpty()
    //   executionDay >= 1 && executionDay <= 28
    // Set status = ACTIVE, createdAt = Instant.now()
    // Return new entity
}
```

**Lombok:** `@Getter`, `@NoArgsConstructor(access = PROTECTED)`

### 1.4 `PlanOrder.java` — Entity (inside PlanExecution aggregate)

**File:** `domain/model/PlanOrder.java`

**Type:** `@Entity`, `@Table(name = "plan_orders")`

**Fields:**
| Field          | Type          | Annotation                              |
|----------------|---------------|-----------------------------------------|
| `orderId`      | `UUID`        | `@Id`                                   |
| `instrument`   | `String`      | `@Column(nullable=false)`               |
| `amount`       | `BigDecimal`  | `@Column(nullable=false, precision=19, scale=4)` |
| `status`       | `OrderStatus` | `@Enumerated(STRING)`, `@Column(nullable=false)` |
| `failureReason`| `String`      | `@Column(nullable=true)`                |

**Behavior methods:**
```java
public boolean markFilled() {
    if (this.status != OrderStatus.PENDING) return false;  // idempotent guard
    this.status = OrderStatus.FILLED;
    return true;  // true = state actually changed
}

public boolean markRejected(String reason) {
    if (this.status != OrderStatus.PENDING) return false;  // idempotent guard
    this.status = OrderStatus.REJECTED;
    this.failureReason = reason;
    return true;
}

public boolean isResolved() {
    return this.status == OrderStatus.FILLED || this.status == OrderStatus.REJECTED;
}
```

**Why return boolean?** The handler needs to know if the state actually changed (to decide whether to emit an event). If `markFilled()` returns `false`, the event was a duplicate and no event should be emitted.

**Static factory:**
```java
public static PlanOrder create(UUID orderId, String instrument, BigDecimal amount) {
    // status = PENDING, failureReason = null
}
```

### 1.5 `PlanExecution.java` — Aggregate Root

**File:** `domain/model/PlanExecution.java`

**Type:** `@Entity`, `@Table(name = "plan_executions", uniqueConstraints = @UniqueConstraint(columnNames = {"plan_id", "execution_date"}))`

**Fields:**
| Field          | Type                  | Annotation                              |
|----------------|-----------------------|-----------------------------------------|
| `executionId`  | `UUID`                | `@Id`                                   |
| `planId`       | `UUID`                | `@Column(name="plan_id", nullable=false)`|
| `executionDate`| `LocalDate`           | `@Column(name="execution_date", nullable=false)` |
| `status`       | `ExecutionStatus`     | `@Enumerated(STRING)`, `@Column(nullable=false)` |
| `result`       | `ExecutionResult`     | `@Enumerated(STRING)`, `@Column(nullable=true)` |
| `orders`       | `List<PlanOrder>`     | `@OneToMany(cascade=ALL, orphanRemoval=true, fetch=EAGER)`, `@JoinColumn(name="execution_id")` |

**Why `fetch=EAGER` for orders?** Every operation on a `PlanExecution` needs access to its orders — `allOrdersResolved()`, `findOrderById()`, `computeResult()`. Lazy fetching would cause N+1 queries or `LazyInitializationException` outside a transaction boundary. Since order counts are small (bounded by the number of plan investments, typically 2-10), eager loading is acceptable and avoids complexity. JPA default for `@OneToMany` is `LAZY` — we override intentionally.

**Behavior methods:**
```java
public void addOrder(PlanOrder order) {
    this.orders.add(order);
}

public boolean allOrdersResolved() {
    return orders.stream().allMatch(PlanOrder::isResolved);
}

public ExecutionResult computeResult() {
    long filled = orders.stream().filter(o -> o.getStatus() == OrderStatus.FILLED).count();
    if (filled == orders.size()) return ExecutionResult.FULLY_FILLED;
    if (filled == 0) return ExecutionResult.FULLY_REJECTED;
    return ExecutionResult.PARTIALLY_FILLED;
}

public boolean complete() {
    if (this.status != ExecutionStatus.PENDING) return false;  // idempotent guard
    this.status = ExecutionStatus.COMPLETED;
    this.result = computeResult();
    return true;
}

public Optional<PlanOrder> findOrderById(UUID orderId) {
    return orders.stream().filter(o -> o.getOrderId().equals(orderId)).findFirst();
}
```

**Static factory:**
```java
public static PlanExecution create(UUID executionId, UUID planId, LocalDate executionDate) {
    // status = PENDING, result = null, orders = new ArrayList<>()
}
```

### 1.6 Repositories

**File:** `domain/repository/InvestmentPlanRepository.java`
```java
public interface InvestmentPlanRepository extends JpaRepository<InvestmentPlan, UUID> {
    // No custom methods needed — findById and existsById are sufficient
}
```

**File:** `domain/repository/PlanExecutionRepository.java`
```java
public interface PlanExecutionRepository extends JpaRepository<PlanExecution, UUID> {

    boolean existsByPlanIdAndExecutionDate(UUID planId, LocalDate executionDate);

    @Query("SELECT e FROM PlanExecution e JOIN e.orders o WHERE o.orderId = :orderId")
    Optional<PlanExecution> findByOrderId(@Param("orderId") UUID orderId);
}
```

### Unit Tests for Phase 1

**File:** `src/test/java/com/fintech/ivpcommandservice/domain/model/PlanInvestmentTest.java`

| Test | What | Assert |
|------|------|--------|
| `create_withValidInputs_succeeds` | instrument="AAPL", amount=100 | No exception, fields set correctly |
| `create_withBlankInstrument_throwsException` | instrument="" | InvalidCommandException |
| `create_withNullInstrument_throwsException` | instrument=null | InvalidCommandException |
| `create_withZeroAmount_throwsException` | amount=0 | InvalidCommandException |
| `create_withNegativeAmount_throwsException` | amount=-50 | InvalidCommandException |

**File:** `src/test/java/com/fintech/ivpcommandservice/domain/model/InvestmentPlanTest.java`

| Test | What | Assert |
|------|------|--------|
| `create_withValidInputs_succeeds` | All valid fields | status=ACTIVE, createdAt set, fields match |
| `create_withNullUserId_throwsException` | userId=null | InvalidCommandException |
| `create_withBlankName_throwsException` | name="" | InvalidCommandException |
| `create_withEmptyInvestments_throwsException` | investments=[] | InvalidCommandException |
| `create_withExecutionDay0_throwsException` | executionDay=0 | InvalidCommandException |
| `create_withExecutionDay29_throwsException` | executionDay=29 | InvalidCommandException |
| `create_withExecutionDay1_succeeds` | executionDay=1 | No exception |
| `create_withExecutionDay28_succeeds` | executionDay=28 | No exception |

**File:** `src/test/java/com/fintech/ivpcommandservice/domain/model/PlanOrderTest.java`

| Test | What | Assert |
|------|------|--------|
| `markFilled_whenPending_returnsTrue` | status=PENDING → markFilled() | returns true, status=FILLED |
| `markFilled_whenAlreadyFilled_returnsFalse` | status=FILLED → markFilled() | returns false, status still FILLED |
| `markFilled_whenRejected_returnsFalse` | status=REJECTED → markFilled() | returns false, status still REJECTED |
| `markRejected_whenPending_returnsTrue` | status=PENDING → markRejected("reason") | returns true, status=REJECTED, failureReason="reason" |
| `markRejected_whenAlreadyFilled_returnsFalse` | status=FILLED → markRejected() | returns false |
| `markRejected_whenAlreadyRejected_returnsFalse` | status=REJECTED → markRejected() | returns false |
| `isResolved_whenPending_returnsFalse` | status=PENDING | false |
| `isResolved_whenFilled_returnsTrue` | status=FILLED | true |
| `isResolved_whenRejected_returnsTrue` | status=REJECTED | true |

**File:** `src/test/java/com/fintech/ivpcommandservice/domain/model/PlanExecutionTest.java`

| Test | What | Assert |
|------|------|--------|
| `allOrdersResolved_noOrders_returnsTrue` | empty orders list | true (vacuously) |
| `allOrdersResolved_allPending_returnsFalse` | 2 PENDING orders | false |
| `allOrdersResolved_onePendingOneFilled_returnsFalse` | mixed | false |
| `allOrdersResolved_allFilled_returnsTrue` | 2 FILLED orders | true |
| `allOrdersResolved_mixedFilledRejected_returnsTrue` | 1 FILLED + 1 REJECTED | true |
| `computeResult_allFilled_returnsFullyFilled` | 2/2 FILLED | FULLY_FILLED |
| `computeResult_allRejected_returnsFullyRejected` | 0/2 FILLED | FULLY_REJECTED |
| `computeResult_mixed_returnsPartiallyFilled` | 1/2 FILLED | PARTIALLY_FILLED |
| `complete_whenPending_returnsTrue` | status=PENDING | true, status=COMPLETED, result set |
| `complete_whenAlreadyCompleted_returnsFalse` | status=COMPLETED | false |
| `findOrderById_exists_returnsOrder` | known orderId | Optional.of(order) |
| `findOrderById_notExists_returnsEmpty` | unknown orderId | Optional.empty() |

### Repository Tests (Phase 1 — `@DataJpaTest` + Testcontainers)

Custom JPQL queries must be verified against a real database. These use `@DataJpaTest` with Testcontainers PostgreSQL (via `@ServiceConnection`).

**File:** `src/test/java/com/fintech/ivpcommandservice/domain/repository/PlanExecutionRepositoryTest.java`

**Strategy:** `@DataJpaTest` + `@Import(TestcontainersConfiguration.class)` — only loads JPA slice, not full application context.

| Test | Setup | Action | Assert |
|------|-------|--------|--------|
| `findByOrderId_existingOrder_returnsExecution` | Save execution with 2 orders | `findByOrderId(order1.id)` | `Optional.of(execution)` with correct executionId |
| `findByOrderId_unknownOrder_returnsEmpty` | Save execution with orders | `findByOrderId(unknownUUID)` | `Optional.empty()` |
| `existsByPlanIdAndExecutionDate_exists_returnsTrue` | Save execution(planA, 2026-03-01) | `existsByPlanIdAndExecutionDate(planA, 2026-03-01)` | `true` |
| `existsByPlanIdAndExecutionDate_notExists_returnsFalse` | Empty DB | `existsByPlanIdAndExecutionDate(planA, 2026-03-01)` | `false` |
| `existsByPlanIdAndExecutionDate_samePlanDifferentDate_returnsFalse` | Save execution(planA, 2026-03-01) | `existsByPlanIdAndExecutionDate(planA, 2026-04-01)` | `false` |
| `uniqueConstraint_samePlanAndDate_throwsException` | Save execution(planA, 2026-03-01) | Save another execution(planA, 2026-03-01) | `DataIntegrityViolationException` |

---

## Phase 2: Kafka Infrastructure (DTOs, Producers, Consumers, Config)

### 2.1 Command/Event DTOs

All DTOs use Java 21 **records** (JEP 395) for immutability and compactness. Inbound/outbound message types
are organized under **sealed interfaces** (JEP 409) for exhaustive pattern matching — see [ADR-003](../architecture/ADR-003-kafka-topic-design.md) and [ADR-004](../architecture/ADR-004-domain-model-design.md).

**Sealed interfaces** (under `command/inbound/` and `event/`):

**`IvpCommand.java`** — sealed marker for all inbound commands:
```java
public sealed interface IvpCommand permits CreatePlanCommand, ExecutePlanCommand {}
```

**`OrderEvent.java`** — sealed marker for all inbound order events:
```java
public sealed interface OrderEvent permits OrderExecutedEvent, OrderFailedEvent {}
```

**`IvpEvent.java`** — sealed marker for all outbound IVP events:
```java
public sealed interface IvpEvent
    permits PlanCreatedEvent, PlanOrderFilledEvent,
            PlanOrderRejectedEvent, PlanExecutionCompletedEvent {}
```

**Inbound commands** (under `command/inbound/`):

**`CreatePlanCommand.java`** — Java record:
```java
public record CreatePlanCommand(
    UUID userId,
    String name,
    List<PlanInvestmentDto> investments,
    int executionDay,
    @JsonProperty("idempotencyKey") String idempotencyKey  // optional
) implements IvpCommand {}
```

**`PlanInvestmentDto.java`** — Java record:
```java
public record PlanInvestmentDto(String instrument, BigDecimal amount) {}
```

**`ExecutePlanCommand.java`** — Java record:
```java
public record ExecutePlanCommand(UUID planId, LocalDate executionDate) implements IvpCommand {}
```

**Outbound commands** (under `command/outbound/`):

**`CreateOrderCommand.java`** — Java record:
```java
public record CreateOrderCommand(
    UUID orderId,
    UUID userId,
    String instrument,
    BigDecimal amount,
    OrderDirection orderDirection,
    UUID planId,
    UUID executionId
) {}
```

**`OrderDirection.java`** — enum: `BUY`, `SELL`

**Inbound events** (under `event/inbound/`):

**`OrderExecutedEvent.java`** — Java record:
```java
public record OrderExecutedEvent(
    UUID orderId,
    UUID planId,       // extended: may be null (fallback)
    UUID executionId   // extended: may be null (fallback)
) implements OrderEvent {}
```

**`OrderFailedEvent.java`** — Java record:
```java
public record OrderFailedEvent(
    UUID orderId,
    String reason,
    UUID planId,       // extended: may be null
    UUID executionId   // extended: may be null
) implements OrderEvent {}
```

**Outbound events** (under `event/outbound/`):

**`PlanCreatedEvent.java`** — Java record:
```java
public record PlanCreatedEvent(
    UUID eventId,
    UUID planId,
    UUID userId,
    String name,
    List<PlanInvestmentDto> investments,
    int executionDay,
    Instant timestamp
) implements IvpEvent {}
```

**`PlanOrderFilledEvent.java`** — Java record:
```java
public record PlanOrderFilledEvent(
    UUID eventId, UUID planId, UUID executionId,
    UUID orderId, String instrument, BigDecimal amount,
    Instant timestamp
) implements IvpEvent {}
```

**`PlanOrderRejectedEvent.java`** — Java record:
```java
public record PlanOrderRejectedEvent(
    UUID eventId, UUID planId, UUID executionId,
    UUID orderId, String instrument, BigDecimal amount,
    String reason, Instant timestamp
) implements IvpEvent {}
```

**`PlanExecutionCompletedEvent.java`** — Java record:
```java
public record PlanExecutionCompletedEvent(
    UUID eventId, UUID planId, UUID executionId,
    LocalDate executionDate, ExecutionResult result,
    int totalOrders, int filledOrders, int rejectedOrders,
    Instant timestamp
) implements IvpEvent {}
```

### 2.2 Exceptions

**File:** `exception/InvalidCommandException.java`
```java
public class InvalidCommandException extends RuntimeException {
    public InvalidCommandException(String message) { super(message); }
}
```

**File:** `exception/PlanNotFoundException.java`
```java
public class PlanNotFoundException extends RuntimeException {
    public PlanNotFoundException(UUID planId) {
        super("Investment plan not found: " + planId);
    }
}
```

**File:** `exception/DuplicateExecutionException.java`
```java
public class DuplicateExecutionException extends RuntimeException {
    public DuplicateExecutionException(UUID planId, LocalDate executionDate) {
        super("Execution already exists for plan=" + planId + " date=" + executionDate);
    }
}
```

### 2.3 Kafka Producers

**Serialization strategy:** Both producers and consumers use `KafkaTemplate<String, String>` with manual `ObjectMapper` serialization. This avoids Spring Boot auto-configuration conflicts from having two `KafkaTemplate` types, and ensures the same `ObjectMapper` instance (with `jackson-datatype-jsr310` for `LocalDate`/`Instant`) is used consistently.

**File:** `kafka/producer/IvpEventProducer.java`

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class IvpEventProducer {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.kafka.topics.ivp-events}")
    private String ivpEventsTopic;

    public void publishPlanCreated(PlanCreatedEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanCreated", event);
    }

    public void publishPlanOrderFilled(PlanOrderFilledEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanOrderFilled", event);
    }

    public void publishPlanOrderRejected(PlanOrderRejectedEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanOrderRejected", event);
    }

    public void publishPlanExecutionCompleted(PlanExecutionCompletedEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanExecutionCompleted", event);
    }

    private void send(String topic, String key, String eventType, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, json);
            record.headers().add("eventType", eventType.getBytes(StandardCharsets.UTF_8));
            kafkaTemplate.send(record)
                .whenComplete((result, ex) -> {
                    if (ex != null) log.error("Failed to publish {} to {}: {}", eventType, topic, ex.getMessage());
                    else log.info("Published {} to {} [partition={}, offset={}]", eventType, topic,
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize {} event: {}", eventType, e.getMessage());
        }
    }
}
```

**File:** `kafka/producer/OrderCommandProducer.java`

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderCommandProducer {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.kafka.topics.order-commands}")
    private String orderCommandsTopic;

    public void publishCreateOrder(CreateOrderCommand command) {
        try {
            String json = objectMapper.writeValueAsString(command);
            ProducerRecord<String, String> record =
                new ProducerRecord<>(orderCommandsTopic, command.orderId().toString(), json);
            record.headers().add("commandType", "CreateOrder".getBytes(StandardCharsets.UTF_8));
            kafkaTemplate.send(record)
                .whenComplete((result, ex) -> {
                    if (ex != null) log.error("Failed to publish CreateOrder: {}", ex.getMessage());
                    else log.info("Published CreateOrder orderId={} to order-commands", command.orderId());
                });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize CreateOrder command: {}", e.getMessage());
        }
    }
}
```

### 2.4 Kafka Consumers

**File:** `kafka/consumer/IvpCommandConsumer.java`

Uses Java 21 **sealed interface** + **pattern matching `switch`** for type-safe, exhaustive command routing.

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class IvpCommandConsumer {
    private final CreatePlanCommandHandler createPlanHandler;
    private final ExecutePlanCommandHandler executePlanHandler;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "${app.kafka.topics.ivp-commands}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        try {
            IvpCommand command = deserialize(record);
            dispatch(command);
        } catch (Exception e) {
            handleError(e, record);
        }
    }

    // Pattern matching switch on sealed interface — compiler enforces exhaustiveness
    private void dispatch(IvpCommand command) {
        switch (command) {
            case CreatePlanCommand cmd  -> createPlanHandler.handle(cmd);
            case ExecutePlanCommand cmd -> executePlanHandler.handle(cmd);
        }
    }

    private IvpCommand deserialize(ConsumerRecord<String, String> record) throws Exception {
        String type = extractHeader(record, "commandType");
        return switch (type) {
            case "CreatePlan"  -> objectMapper.readValue(record.value(), CreatePlanCommand.class);
            case "ExecutePlan" -> objectMapper.readValue(record.value(), ExecutePlanCommand.class);
            default            -> inferFromPayload(record.value());
        };
    }

    private IvpCommand inferFromPayload(String payload) throws Exception {
        JsonNode node = objectMapper.readTree(payload);
        if (node.has("investments")) {
            return objectMapper.treeToValue(node, CreatePlanCommand.class);
        } else if (node.has("planId") && node.has("executionDate")) {
            return objectMapper.treeToValue(node, ExecutePlanCommand.class);
        }
        throw new IllegalArgumentException("Unknown command type: " + payload);
    }

    // Pattern matching switch on exception type (Java 21)
    private void handleError(Exception e, ConsumerRecord<String, String> record) {
        switch (e) {
            case InvalidCommandException ice ->
                log.warn("Invalid command, skipping: {}", ice.getMessage());
            case PlanNotFoundException pnfe ->
                log.warn("Plan not found, skipping: {}", pnfe.getMessage());
            case DuplicateExecutionException dee ->
                log.info("Duplicate execution (idempotent), skipping: {}", dee.getMessage());
            case DataIntegrityViolationException dive ->
                log.info("DB constraint violation (idempotent duplicate): {}", dive.getMessage());
            default ->
                log.error("Unexpected error processing ivp-commands message: {}", record.value(), e);
        }
    }

    private String extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : "";
    }
}
```

**File:** `kafka/consumer/OrderEventConsumer.java`

Uses Java 21 **sealed interface** + **pattern matching `switch`** for type-safe event routing.

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {
    private final OrderEventHandler orderEventHandler;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "${app.kafka.topics.order-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        try {
            OrderEvent event = deserialize(record);
            dispatch(event);
        } catch (Exception e) {
            log.error("Error processing order-events message: {}", record.value(), e);
        }
    }

    // Pattern matching switch on sealed interface — compiler enforces exhaustiveness
    private void dispatch(OrderEvent event) {
        switch (event) {
            case OrderExecutedEvent evt -> orderEventHandler.handleOrderExecuted(evt);
            case OrderFailedEvent evt   -> orderEventHandler.handleOrderFailed(evt);
        }
    }

    private OrderEvent deserialize(ConsumerRecord<String, String> record) throws Exception {
        String type = extractHeader(record, "eventType");
        return switch (type) {
            case "OrderExecuted" -> objectMapper.readValue(record.value(), OrderExecutedEvent.class);
            case "OrderFailed"   -> objectMapper.readValue(record.value(), OrderFailedEvent.class);
            default              -> inferFromPayload(record.value());
        };
    }

    private OrderEvent inferFromPayload(String payload) throws Exception {
        JsonNode node = objectMapper.readTree(payload);
        if (node.has("reason")) {
            return objectMapper.treeToValue(node, OrderFailedEvent.class);
        }
        return objectMapper.treeToValue(node, OrderExecutedEvent.class);
    }

    private String extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : "";
    }
}
```

### Unit Tests for Phase 2

**File:** `src/test/java/com/fintech/ivpcommandservice/command/CreatePlanCommandTest.java`

| Test | What | Assert |
|------|------|--------|
| `deserialize_validJson_succeeds` | JSON string → CreatePlanCommand | All fields populated correctly |
| `deserialize_withIdempotencyKey_succeeds` | JSON with idempotencyKey | idempotencyKey is set |
| `deserialize_withoutIdempotencyKey_defaultsNull` | JSON without key | idempotencyKey == null |

**File:** `src/test/java/com/fintech/ivpcommandservice/event/outbound/PlanExecutionCompletedEventTest.java`

| Test | What | Assert |
|------|------|--------|
| `serialize_containsAllFields` | Event → JSON | All fields present in JSON output |
| `executionResult_serializesAsString` | PARTIALLY_FILLED | "PARTIALLY_FILLED" in JSON |

---

## Phase 3: Command Handlers

### 3.1 `CreatePlanCommandHandler.java`

**File:** `handler/CreatePlanCommandHandler.java`

**Dependencies injected:** `InvestmentPlanRepository`, `IvpEventProducer`

**Method:** `public void handle(CreatePlanCommand command)`

**Step-by-step logic:**

```
1. VALIDATE
   - command.userId() != null            → else throw InvalidCommandException("userId must not be null")
   - command.name() != null && !blank    → else throw InvalidCommandException("Plan name must not be blank")
   - command.investments() != null && !empty → else throw InvalidCommandException("Investments must not be empty")
   - command.executionDay() >= 1 && <= 28 → else throw InvalidCommandException("Execution day must be 1-28")
   - Each investment: instrument not blank, amount > 0

2. RESOLVE PLAN ID
   - if command.idempotencyKey() != null && !blank:
       planId = UUID.nameUUIDFromBytes(command.idempotencyKey().getBytes(UTF_8))
     else:
       planId = UUID.randomUUID()

3. IDEMPOTENCY CHECK
   - if planRepository.existsById(planId):
       log.info("Plan {} already exists, skipping (idempotent)", planId)
       return

4. CREATE ENTITY
   - Convert PlanInvestmentDto list → PlanInvestment list
   - InvestmentPlan plan = InvestmentPlan.create(planId, userId, name, investments, executionDay)

5. PERSIST (inside @Transactional boundary)
   - planRepository.save(plan)
   - (If DataIntegrityViolationException → caught in consumer, treated as idempotent)

6. EMIT EVENT (AFTER transaction commits — outside @Transactional)
   - Build PlanCreatedEvent with eventId=UUID.randomUUID(), timestamp=Instant.now()
   - ivpEventProducer.publishPlanCreated(event)
```

**Annotation:** `@Service`

**Transactional boundary:** Only the DB write (step 5) is `@Transactional`. The Kafka publish (step 6) happens **after** the transaction commits. This avoids the dual-write problem where a committed DB transaction + failed Kafka publish would leave the system in an inconsistent state that the idempotency check would then skip on retry.

**Implementation pattern:**

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class CreatePlanCommandHandler {
    private final InvestmentPlanRepository planRepository;
    private final IvpEventProducer ivpEventProducer;

    public void handle(CreatePlanCommand command) {
        // 1-4: validate, resolve ID, check idempotency, create entity
        InvestmentPlan plan = createPlan(command);
        if (plan == null) return;  // idempotent skip

        // 5: persist (transactional)
        persistPlan(plan);

        // 6: emit event (after commit)
        ivpEventProducer.publishPlanCreated(buildEvent(plan));
    }

    @Transactional
    protected InvestmentPlan persistPlan(InvestmentPlan plan) {
        return planRepository.save(plan);
    }
}
```

### 3.2 `ExecutePlanCommandHandler.java`

**File:** `handler/ExecutePlanCommandHandler.java`

**Dependencies:** `InvestmentPlanRepository`, `PlanExecutionRepository`, `OrderCommandProducer`

**Method:** `public void handle(ExecutePlanCommand command)`

**Step-by-step logic:**

```
1. LOOKUP PLAN
   - plan = planRepository.findById(command.planId())
       → else throw PlanNotFoundException(command.planId())

2. IDEMPOTENCY CHECK
   - if executionRepository.existsByPlanIdAndExecutionDate(planId, executionDate):
       log.info("Execution for plan={} date={} already exists, skipping", planId, executionDate)
       return

3. CREATE EXECUTION + ORDERS
   - executionId = UUID.randomUUID()
   - execution = PlanExecution.create(executionId, planId, executionDate)
   - for each PlanInvestment in plan.getInvestments():
       orderId = UUID.randomUUID()
       order = PlanOrder.create(orderId, investment.getInstrument(), investment.getAmount())
       execution.addOrder(order)

4. PERSIST (inside @Transactional boundary)
   - executionRepository.save(execution)
   - (If DataIntegrityViolationException → caught in consumer, treated as idempotent)

5. EMIT CREATEORDER COMMANDS (AFTER transaction commits — outside @Transactional)
   - for each PlanOrder in execution.getOrders():
       CreateOrderCommand cmd = new CreateOrderCommand(
           order.getOrderId(), plan.getUserId(),
           order.getInstrument(), order.getAmount(),
           OrderDirection.BUY,
           plan.getPlanId(), execution.getExecutionId()
       )
       orderCommandProducer.publishCreateOrder(cmd)
```

**Annotation:** `@Service`

**Transactional boundary:** Only step 4 (DB persist) is `@Transactional`. Kafka publishes (step 5) happen after the transaction commits. If Kafka publish fails for some orders, the next `ExecutePlan` retry will hit the idempotency check and skip. To handle this edge case properly, the Transactional Outbox pattern is recommended (see future improvements).

**Implementation pattern:**

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class ExecutePlanCommandHandler {
    private final InvestmentPlanRepository planRepository;
    private final PlanExecutionRepository executionRepository;
    private final OrderCommandProducer orderCommandProducer;

    public void handle(ExecutePlanCommand command) {
        // 1-2: lookup plan, check idempotency
        InvestmentPlan plan = planRepository.findById(command.planId())
            .orElseThrow(() -> new PlanNotFoundException(command.planId()));

        if (executionRepository.existsByPlanIdAndExecutionDate(command.planId(), command.executionDate())) {
            log.info("Execution already exists, skipping");
            return;
        }

        // 3-4: create execution + orders, persist (transactional)
        PlanExecution execution = createAndPersist(plan, command.executionDate());

        // 5: emit CreateOrder commands (after commit)
        publishOrders(execution, plan);
    }

    @Transactional
    protected PlanExecution createAndPersist(InvestmentPlan plan, LocalDate executionDate) {
        // create execution, add orders, save
    }

    private void publishOrders(PlanExecution execution, InvestmentPlan plan) {
        for (PlanOrder order : execution.getOrders()) {
            orderCommandProducer.publishCreateOrder(/* build command */);
        }
    }
}
```

### Unit Tests for Phase 3

**File:** `src/test/java/com/fintech/ivpcommandservice/handler/CreatePlanCommandHandlerTest.java`

**Strategy:** Unit test with mocked `InvestmentPlanRepository` and `IvpEventProducer`.

| Test | Setup | Action | Verify |
|------|-------|--------|--------|
| `handle_validCommand_createsPlanAndEmitsEvent` | existsById→false | handle(valid cmd) | save() called with correct entity, publishPlanCreated() called with matching event |
| `handle_withIdempotencyKey_usesDeterministicUUID` | existsById→false | handle(cmd with key="abc") | save() called, planId == UUID.nameUUIDFromBytes("abc") |
| `handle_duplicatePlan_skipsWithoutError` | existsById→true | handle(cmd) | save() NOT called, publishPlanCreated() NOT called |
| `handle_nullUserId_throwsInvalidCommand` | — | handle(cmd with null userId) | InvalidCommandException thrown |
| `handle_blankName_throwsInvalidCommand` | — | handle(cmd with name="") | InvalidCommandException thrown |
| `handle_emptyInvestments_throwsInvalidCommand` | — | handle(cmd with investments=[]) | InvalidCommandException thrown |
| `handle_executionDay0_throwsInvalidCommand` | — | handle(cmd with day=0) | InvalidCommandException thrown |
| `handle_executionDay29_throwsInvalidCommand` | — | handle(cmd with day=29) | InvalidCommandException thrown |
| `handle_invalidInvestment_negativeAmount_throwsInvalidCommand` | — | handle(cmd with amount=-10) | InvalidCommandException thrown |

**File:** `src/test/java/com/fintech/ivpcommandservice/handler/ExecutePlanCommandHandlerTest.java`

**Strategy:** Unit test with mocked repos and producers.

| Test | Setup | Action | Verify |
|------|-------|--------|--------|
| `handle_validPlan_createsExecutionAndPublishesOrders` | findById→plan(2 investments), existsByDate→false | handle(cmd) | save() with execution containing 2 orders, publishCreateOrder() called 2x |
| `handle_unknownPlan_throwsPlanNotFound` | findById→empty | handle(cmd) | PlanNotFoundException thrown |
| `handle_duplicateExecution_skipsWithoutError` | findById→plan, existsByDate→true | handle(cmd) | save() NOT called, publishCreateOrder() NOT called |
| `handle_createsCorrectCreateOrderCommand` | findById→plan, existsByDate→false | handle(cmd) | Verify CreateOrderCommand has correct userId, instrument, amount, direction=BUY, planId, executionId |

---

## Phase 4: Order Event Handler

### 4.1 `OrderEventHandler.java`

**File:** `handler/OrderEventHandler.java`

**Dependencies:** `PlanExecutionRepository`, `IvpEventProducer`

**Method:** `public void handleOrderExecuted(OrderExecutedEvent event)`

**Step-by-step logic:**

```
1. FIND EXECUTION
   - execution = findExecution(event.orderId(), event.executionId())
   - if null:
       log.warn("No execution found for orderId={}, skipping", event.orderId())
       return

2. FIND ORDER
   - order = execution.findOrderById(event.orderId())
   - if empty:
       log.warn("No order found with orderId={} in execution={}", orderId, executionId)
       return

3. MARK FILLED (idempotent)
   - boolean changed = order.markFilled()
   - if !changed:
       log.info("Order {} already processed (status={}), skipping", orderId, order.getStatus())
       return

4. PERSIST
   - executionRepository.save(execution)

5. EMIT PlanOrderFilled
   - ivpEventProducer.publishPlanOrderFilled(new PlanOrderFilledEvent(...))

6. CHECK COMPLETION
   - if execution.allOrdersResolved():
       boolean completed = execution.complete()
       if completed:
           executionRepository.save(execution)
           ivpEventProducer.publishPlanExecutionCompleted(new PlanExecutionCompletedEvent(...))
```

**Method:** `public void handleOrderFailed(OrderFailedEvent event)`

Same flow as `handleOrderExecuted` but:
- Step 3: `order.markRejected(event.reason())` instead of `markFilled()`
- Step 5: Emit `PlanOrderRejected` instead of `PlanOrderFilled`

**Private helper:** `findExecution(UUID orderId, UUID executionId)`

```java
private PlanExecution findExecution(UUID orderId, UUID executionId) {
    // Primary: direct lookup by executionId (from extended contract)
    if (executionId != null) {
        Optional<PlanExecution> byId = executionRepository.findById(executionId);
        if (byId.isPresent()) return byId.get();
    }
    // Fallback: JOIN query by orderId
    return executionRepository.findByOrderId(orderId).orElse(null);
}
```

**Annotation:** `@Service`, `@Transactional`

### Unit Tests for Phase 4

**File:** `src/test/java/com/fintech/ivpcommandservice/handler/OrderEventHandlerTest.java`

**Strategy:** Unit test with mocked `PlanExecutionRepository` and `IvpEventProducer`.

**OrderExecuted tests:**

| Test | Setup | Action | Verify |
|------|-------|--------|--------|
| `handleOrderExecuted_validOrder_marksFilledAndEmitsEvent` | execution with O1:PENDING, O2:PENDING | handleOrderExecuted(O1) | O1.status=FILLED, save() called, publishPlanOrderFilled() called |
| `handleOrderExecuted_lastOrder_triggersCompletion` | execution with O1:FILLED, O2:PENDING | handleOrderExecuted(O2) | O2.status=FILLED, publishPlanOrderFilled(), publishPlanExecutionCompleted(FULLY_FILLED) |
| `handleOrderExecuted_duplicateEvent_skips` | execution with O1:FILLED | handleOrderExecuted(O1) | save() NOT called, publishPlanOrderFilled() NOT called |
| `handleOrderExecuted_unknownExecution_skips` | findById→empty, findByOrderId→empty | handleOrderExecuted(unknown) | No exception, no publish |
| `handleOrderExecuted_unknownOrderInExecution_skips` | execution found but order not in it | handleOrderExecuted(wrong orderId) | No exception, no publish |
| `handleOrderExecuted_withoutExecutionId_fallsBackToOrderIdQuery` | executionId=null, findByOrderId→execution | handleOrderExecuted(event) | Order processed normally via fallback |

**OrderFailed tests:**

| Test | Setup | Action | Verify |
|------|-------|--------|--------|
| `handleOrderFailed_validOrder_marksRejectedAndEmitsEvent` | execution with O1:PENDING | handleOrderFailed(O1, "reason") | O1.status=REJECTED, failureReason="reason", publishPlanOrderRejected() |
| `handleOrderFailed_lastOrder_triggersCompletion_fullyRejected` | execution with O1:REJECTED, O2:PENDING | handleOrderFailed(O2, "reason") | publishPlanExecutionCompleted(FULLY_REJECTED) |
| `handleOrderFailed_lastOrder_triggersCompletion_partiallyFilled` | execution with O1:FILLED, O2:PENDING | handleOrderFailed(O2, "reason") | publishPlanExecutionCompleted(PARTIALLY_FILLED) |
| `handleOrderFailed_duplicateEvent_skips` | execution with O1:REJECTED | handleOrderFailed(O1, "reason") | save() NOT called, no event |
| `handleOrderFailed_unknownExecution_skips` | no execution found | handleOrderFailed(unknown) | No exception |

---

## Phase 5: Integration Tests (Testcontainers)

### 5.1 Test Infrastructure Setup

**File:** `src/test/java/com/fintech/ivpcommandservice/TestcontainersConfiguration.java`

**Update to include PostgreSQL and Kafka containers with Spring Boot 4 `@ServiceConnection`:**

No `@DynamicPropertySource` needed — Spring Boot 4 auto-wires datasource and Kafka bootstrap servers from the container.

```java
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

    @Bean
    @ServiceConnection  // Spring Boot 4: auto-configures spring.datasource.*
    PostgreSQLContainer<?> postgresContainer() {
        return new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"));
    }

    @Bean
    @ServiceConnection  // Spring Boot 4: auto-configures spring.kafka.bootstrap-servers
    KafkaContainer kafkaContainer() {
        return new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));
    }
}
```

**File:** `src/test/java/com/fintech/ivpcommandservice/BaseIntegrationTest.java`

**Abstract base class for all integration tests:**

```java
@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Testcontainers
public abstract class BaseIntegrationTest {

    @Autowired protected KafkaTemplate<String, String> kafkaTemplate;
    @Autowired protected ObjectMapper objectMapper;
    @Autowired protected InvestmentPlanRepository planRepository;
    @Autowired protected PlanExecutionRepository executionRepository;

    // Helper: send command to ivp-commands with type header
    protected void sendCommand(String commandType, Object command) { ... }

    // Helper: send event to order-events with type header
    protected void sendOrderEvent(String eventType, Object event) { ... }

    // Helper: consume from topic with timeout
    protected List<ConsumerRecord<String, String>> consumeFromTopic(String topic, int expectedCount, Duration timeout) { ... }
}
```

### 5.2 Integration Test Classes

**File:** `src/test/java/com/fintech/ivpcommandservice/integration/CreatePlanIntegrationTest.java`

| Test | Flow | Verify |
|------|------|--------|
| `createPlan_happyPath_persistsPlanAndEmitsPlanCreated` | Send CreatePlan → ivp-commands | DB: plan exists with correct fields. Kafka: PlanCreated on ivp-events with planId, userId, name, investments, executionDay |
| `createPlan_validationFailure_emptyInvestments_noEventEmitted` | Send invalid CreatePlan (investments=[]) → ivp-commands | DB: no plan created. Kafka: no message on ivp-events |
| `createPlan_validationFailure_invalidDay_noEventEmitted` | Send invalid CreatePlan (day=30) → ivp-commands | DB: no plan. Kafka: no event |
| `createPlan_validationFailure_blankName_noEventEmitted` | Send invalid CreatePlan (name="") → ivp-commands | DB: no plan. Kafka: no event |
| `createPlan_idempotent_sameKeyTwice_onlyOnePlanCreated` | Send same CreatePlan (idempotencyKey="k1") twice → ivp-commands | DB: exactly 1 plan. Kafka: exactly 1 PlanCreated |

**File:** `src/test/java/com/fintech/ivpcommandservice/integration/ExecutePlanIntegrationTest.java`

| Test | Setup | Flow | Verify |
|------|-------|------|--------|
| `executePlan_happyPath_createsOrdersAndEmitsCreateCommands` | Pre-create plan with 2 investments in DB | Send ExecutePlan → ivp-commands | DB: execution + 2 orders (PENDING). Kafka: 2 CreateOrder on order-commands with correct fields |
| `executePlan_unknownPlan_noExecutionCreated` | No plan in DB | Send ExecutePlan → ivp-commands | DB: no execution. Kafka: no CreateOrder |
| `executePlan_duplicateDate_idempotent_onlyOneExecution` | Pre-create plan, send ExecutePlan twice for same date | Send 2x ExecutePlan → ivp-commands | DB: exactly 1 execution. Kafka: exactly 2 CreateOrder (from first processing only) |

**File:** `src/test/java/com/fintech/ivpcommandservice/integration/OrderResultIntegrationTest.java`

| Test | Setup | Flow | Verify |
|------|-------|------|--------|
| `orderExecuted_happyPath_emitsPlanOrderFilled` | Pre-create plan + execution + 2 orders | Send OrderExecuted(O1) → order-events | DB: O1.status=FILLED. Kafka: PlanOrderFilled on ivp-events |
| `orderFailed_happyPath_emitsPlanOrderRejected` | Pre-create plan + execution + 2 orders | Send OrderFailed(O2, reason) → order-events | DB: O2.status=REJECTED, failureReason set. Kafka: PlanOrderRejected on ivp-events |
| `orderExecuted_duplicate_noSecondEvent` | Pre-create plan + execution + 1 order(FILLED) | Send OrderExecuted(O1) again → order-events | DB: no change. Kafka: no additional PlanOrderFilled |
| `allOrdersFilled_emitsPlanExecutionCompleted_fullyFilled` | Pre-create plan + execution + 2 orders(both PENDING) | Send OrderExecuted(O1), then OrderExecuted(O2) → order-events | DB: execution COMPLETED, result=FULLY_FILLED. Kafka: 2x PlanOrderFilled + 1x PlanExecutionCompleted(FULLY_FILLED) |
| `allOrdersRejected_emitsPlanExecutionCompleted_fullyRejected` | Pre-create plan + execution + 2 orders | Send OrderFailed(O1), then OrderFailed(O2) → order-events | DB: execution COMPLETED, result=FULLY_REJECTED. Kafka: 2x PlanOrderRejected + 1x PlanExecutionCompleted(FULLY_REJECTED) |
| `mixedResults_emitsPlanExecutionCompleted_partiallyFilled` | Pre-create plan + execution + 2 orders | Send OrderExecuted(O1), then OrderFailed(O2) → order-events | DB: execution COMPLETED, result=PARTIALLY_FILLED. Kafka: 1x PlanOrderFilled + 1x PlanOrderRejected + 1x PlanExecutionCompleted(PARTIALLY_FILLED) |

**File:** `src/test/java/com/fintech/ivpcommandservice/integration/FullFlowIntegrationTest.java`

| Test | Flow | Verify |
|------|------|--------|
| `fullFlow_createPlan_executePlan_orderResults_completion` | 1. Send CreatePlan → ivp-commands, wait for PlanCreated. 2. Send ExecutePlan → ivp-commands, wait for CreateOrder(s). 3. Send OrderExecuted(O1) → order-events, wait for PlanOrderFilled. 4. Send OrderFailed(O2) → order-events, wait for PlanOrderRejected + PlanExecutionCompleted | Kafka: exactly 1 PlanCreated, 2 CreateOrder, 1 PlanOrderFilled, 1 PlanOrderRejected, 1 PlanExecutionCompleted(PARTIALLY_FILLED). DB: plan ACTIVE, execution COMPLETED/PARTIALLY_FILLED, O1=FILLED, O2=REJECTED |

---

## Phase Summary: Implementation Order

```
Phase 0: Project Setup (~30 min)
  ├─ 0.1 pom.xml: remove webmvc, add Kafka, PostgreSQL, Testcontainers, Awaitility
  ├─ 0.2 application.properties: web-application-type=none, virtual threads, Kafka, JPA, local dev defaults
  ├─ 0.3 KafkaTopicConfig: auto-create topics (non-blocking if broker unavailable)
  └─ 0.4 docker-compose.yml: PostgreSQL + Kafka (KRaft) for local dev

Phase 1: Domain Model (~60 min)
  ├─ 1.1 Enums (4 files)
  ├─ 1.2 PlanInvestment (@Embeddable + validation)
  ├─ 1.3 InvestmentPlan (@Entity + factory + validation)
  ├─ 1.4 PlanOrder (@Entity + state transitions)
  ├─ 1.5 PlanExecution (@Entity + aggregate behavior, EAGER fetch)
  ├─ 1.6 Repositories (2 interfaces)
  ├─ Unit tests: PlanInvestmentTest, InvestmentPlanTest, PlanOrderTest, PlanExecutionTest
  └─ Repository tests: PlanExecutionRepositoryTest (@DataJpaTest + Testcontainers)

Phase 2: Kafka Infrastructure (~45 min)
  ├─ 2.1 Sealed interfaces (IvpCommand, OrderEvent, IvpEvent) + records (13 files)
  ├─ 2.2 Exceptions (3 classes)
  ├─ 2.3 Producers (IvpEventProducer, OrderCommandProducer)
  ├─ 2.4 Consumers (sealed dispatch + pattern matching switch)
  └─ Unit tests: DTO serialization tests

Phase 3: Command Handlers (~45 min)
  ├─ 3.1 CreatePlanCommandHandler (validate → persist → emit)
  ├─ 3.2 ExecutePlanCommandHandler (lookup → create → emit orders)
  └─ Unit tests: CreatePlanCommandHandlerTest, ExecutePlanCommandHandlerTest

Phase 4: Order Event Handler (~45 min)
  ├─ 4.1 OrderEventHandler (find → update → check completion → emit)
  └─ Unit tests: OrderEventHandlerTest

Phase 5: Integration Tests (~60 min)
  ├─ 5.1 TestcontainersConfiguration (@ServiceConnection) + BaseIntegrationTest
  ├─ 5.2 CreatePlanIntegrationTest (5 tests)
  ├─ 5.3 ExecutePlanIntegrationTest (3 tests)
  ├─ 5.4 OrderResultIntegrationTest (6 tests)
  └─ 5.5 FullFlowIntegrationTest (1 comprehensive E2E test)

Total: ~4.5 hours
Total files: 52 (including 3 sealed interfaces, docker-compose.yml, 1 repository test)
Total test count: ~61 unit tests + 21 integration tests = ~82 tests
```

---

## Test Summary Matrix

| Category | Unit Tests | Integration Tests | Total |
|----------|-----------|-------------------|-------|
| Domain: PlanInvestment | 5 | — | 5 |
| Domain: InvestmentPlan | 8 | — | 8 |
| Domain: PlanOrder | 9 | — | 9 |
| Domain: PlanExecution | 12 | — | 12 |
| Repository: PlanExecutionRepository | — | 6 | 6 |
| DTO Serialization | 3 | — | 3 |
| CreatePlanCommandHandler | 9 | — | 9 |
| ExecutePlanCommandHandler | 4 | — | 4 |
| OrderEventHandler | 11 | — | 11 |
| Create Plan (E2E) | — | 5 | 5 |
| Execute Plan (E2E) | — | 3 | 3 |
| Order Results (E2E) | — | 6 | 6 |
| Full Flow (E2E) | — | 1 | 1 |
| **Total** | **61** | **21** | **82** |

---

## File Creation Order (implementation sequence)

```
 1. pom.xml                                          (update — remove webmvc, add Kafka/PG/Testcontainers/jackson-jsr310)
 2. application.properties                           (update — web-application-type=none, virtual threads, Kafka, JPA, local defaults)
 3. docker-compose.yml                               (new — PostgreSQL + Kafka KRaft for local dev)
 4. config/KafkaTopicConfig.java                     (new)
 5. domain/model/PlanStatus.java                     (new — enum)
 6. domain/model/ExecutionStatus.java                (new — enum)
 7. domain/model/OrderStatus.java                    (new — enum)
 8. domain/model/ExecutionResult.java                (new — enum)
 9. exception/InvalidCommandException.java           (new)
10. exception/PlanNotFoundException.java             (new)
11. exception/DuplicateExecutionException.java       (new)
12. domain/model/PlanInvestment.java                 (new — @Embeddable)
13. domain/model/InvestmentPlan.java                 (new — @Entity, aggregate root)
14. domain/model/PlanOrder.java                      (new — @Entity, state transitions)
15. domain/model/PlanExecution.java                  (new — @Entity, aggregate root, EAGER fetch)
16. domain/repository/InvestmentPlanRepository.java  (new)
17. domain/repository/PlanExecutionRepository.java   (new)
18.   TEST: PlanInvestmentTest.java                  (new — unit)
19.   TEST: InvestmentPlanTest.java                  (new — unit)
20.   TEST: PlanOrderTest.java                       (new — unit)
21.   TEST: PlanExecutionTest.java                   (new — unit)
22.   TEST: PlanExecutionRepositoryTest.java         (new — @DataJpaTest + Testcontainers)
23. command/inbound/IvpCommand.java                  (new — sealed interface)
24. command/inbound/PlanInvestmentDto.java            (new — record)
25. command/inbound/CreatePlanCommand.java            (new — record implements IvpCommand)
26. command/inbound/ExecutePlanCommand.java           (new — record implements IvpCommand)
27. command/outbound/OrderDirection.java              (new — enum)
28. command/outbound/CreateOrderCommand.java          (new — record)
29. event/inbound/OrderEvent.java                    (new — sealed interface)
30. event/inbound/OrderExecutedEvent.java            (new — record implements OrderEvent)
31. event/inbound/OrderFailedEvent.java              (new — record implements OrderEvent)
32. event/outbound/IvpEvent.java                     (new — sealed interface)
33. event/outbound/PlanCreatedEvent.java             (new — record implements IvpEvent)
34. event/outbound/PlanOrderFilledEvent.java         (new — record implements IvpEvent)
35. event/outbound/PlanOrderRejectedEvent.java       (new — record implements IvpEvent)
36. event/outbound/PlanExecutionCompletedEvent.java  (new — record implements IvpEvent)
37. kafka/producer/IvpEventProducer.java             (new — KafkaTemplate<String,String> + ObjectMapper)
38. kafka/producer/OrderCommandProducer.java         (new — KafkaTemplate<String,String> + ObjectMapper)
39. handler/CreatePlanCommandHandler.java            (new — @Transactional only on persist method)
40. handler/ExecutePlanCommandHandler.java           (new — @Transactional only on persist method)
41. handler/OrderEventHandler.java                   (new)
42. kafka/consumer/IvpCommandConsumer.java           (new — sealed dispatch + pattern matching)
43. kafka/consumer/OrderEventConsumer.java           (new — sealed dispatch + pattern matching)
44.   TEST: CreatePlanCommandHandlerTest.java        (new)
45.   TEST: ExecutePlanCommandHandlerTest.java       (new)
46.   TEST: OrderEventHandlerTest.java               (new)
47.   TEST: TestcontainersConfiguration.java         (update — @ServiceConnection)
48.   TEST: BaseIntegrationTest.java                 (new)
49.   TEST: CreatePlanIntegrationTest.java           (new)
50.   TEST: ExecutePlanIntegrationTest.java          (new)
51.   TEST: OrderResultIntegrationTest.java          (new)
52.   TEST: FullFlowIntegrationTest.java             (new)
```

