package com.fintech.ivpcommandservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import com.fintech.ivpcommandservice.domain.model.OrderStatus;
import com.fintech.ivpcommandservice.domain.model.PlanExecution;
import com.fintech.ivpcommandservice.domain.model.PlanInvestment;
import com.fintech.ivpcommandservice.domain.model.PlanOrder;
import com.fintech.ivpcommandservice.event.inbound.OrderExecutedEvent;
import com.fintech.ivpcommandservice.event.inbound.OrderFailedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class OrderResultIntegrationTest extends BaseIntegrationTest {

    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 3, 1);

    private record TestSetup(UUID planId, PlanExecution execution, PlanOrder order1, PlanOrder order2) {}

    private TestSetup createPlanAndExecution() {
        UUID planId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        InvestmentPlan plan = InvestmentPlan.create(
                planId, userId, "Test Plan",
                List.of(
                        new PlanInvestment("AAPL", new BigDecimal("100.00")),
                        new PlanInvestment("GOOGL", new BigDecimal("50.00"))
                ),
                15
        );
        planRepository.save(plan);

        PlanOrder o1 = PlanOrder.create(UUID.randomUUID(), "AAPL", new BigDecimal("100.00"));
        PlanOrder o2 = PlanOrder.create(UUID.randomUUID(), "GOOGL", new BigDecimal("50.00"));

        PlanExecution execution = PlanExecution.create(UUID.randomUUID(), planId, EXECUTION_DATE);
        execution.addOrder(o1);
        execution.addOrder(o2);
        executionRepository.save(execution);

        return new TestSetup(planId, execution, o1, o2);
    }

    @Test
    void orderExecuted_happyPath_emitsPlanOrderFilled() throws Exception {
        TestSetup setup = createPlanAndExecution();

        sendOrderEvent("OrderExecuted",
                new OrderExecutedEvent(setup.order1.getOrderId(), setup.planId, setup.execution.getExecutionId()));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            PlanExecution exec = executionRepository.findById(setup.execution.getExecutionId()).orElseThrow();
            PlanOrder order = exec.findOrderById(setup.order1.getOrderId()).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.FILLED);
        });

        List<ConsumerRecord<String, String>> events = consumeFromTopic("ivp-events", 10, Duration.ofSeconds(5));
        List<ConsumerRecord<String, String>> filledEvents = filterEventsByExecutionId(events, "PlanOrderFilled", setup.execution.getExecutionId());
        assertThat(filledEvents).hasSize(1);

        JsonNode json = objectMapper.readTree(filledEvents.getFirst().value());
        assertThat(json.get("orderId").asText()).isEqualTo(setup.order1.getOrderId().toString());
        assertThat(json.get("instrument").asText()).isEqualTo("AAPL");
    }

    @Test
    void orderFailed_happyPath_emitsPlanOrderRejected() throws Exception {
        TestSetup setup = createPlanAndExecution();

        sendOrderEvent("OrderFailed",
                new OrderFailedEvent(setup.order2.getOrderId(), "insufficient liquidity", setup.planId, setup.execution.getExecutionId()));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            PlanExecution exec = executionRepository.findById(setup.execution.getExecutionId()).orElseThrow();
            PlanOrder order = exec.findOrderById(setup.order2.getOrderId()).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.REJECTED);
        });

        List<ConsumerRecord<String, String>> events = consumeFromTopic("ivp-events", 10, Duration.ofSeconds(5));
        List<ConsumerRecord<String, String>> rejectedEvents = filterEventsByExecutionId(events, "PlanOrderRejected", setup.execution.getExecutionId());
        assertThat(rejectedEvents).hasSize(1);

        JsonNode json = objectMapper.readTree(rejectedEvents.getFirst().value());
        assertThat(json.get("orderId").asText()).isEqualTo(setup.order2.getOrderId().toString());
        assertThat(json.get("reason").asText()).isEqualTo("insufficient liquidity");
    }

    @Test
    void orderExecuted_duplicate_noSecondEvent() throws Exception {
        TestSetup setup = createPlanAndExecution();

        OrderExecutedEvent event = new OrderExecutedEvent(
                setup.order1.getOrderId(), setup.planId, setup.execution.getExecutionId());
        sendOrderEvent("OrderExecuted", event);
        sendOrderEvent("OrderExecuted", event);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            PlanExecution exec = executionRepository.findById(setup.execution.getExecutionId()).orElseThrow();
            PlanOrder order = exec.findOrderById(setup.order1.getOrderId()).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.FILLED);
        });

        Thread.sleep(2000);

        List<ConsumerRecord<String, String>> events = consumeFromTopic("ivp-events", 20, Duration.ofSeconds(3));
        long filledCount = filterEventsByExecutionId(events, "PlanOrderFilled", setup.execution.getExecutionId()).size();
        assertThat(filledCount).isEqualTo(1);
    }

    @Test
    void allOrdersFilled_emitsPlanExecutionCompleted_fullyFilled() throws Exception {
        TestSetup setup = createPlanAndExecution();

        sendOrderEvent("OrderExecuted",
                new OrderExecutedEvent(setup.order1.getOrderId(), setup.planId, setup.execution.getExecutionId()));
        Thread.sleep(1000);
        sendOrderEvent("OrderExecuted",
                new OrderExecutedEvent(setup.order2.getOrderId(), setup.planId, setup.execution.getExecutionId()));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            PlanExecution exec = executionRepository.findById(setup.execution.getExecutionId()).orElseThrow();
            assertThat(exec.getResult()).isNotNull();
        });

        List<ConsumerRecord<String, String>> events = consumeFromTopic("ivp-events", 20, Duration.ofSeconds(5));
        assertThat(filterEventsByExecutionId(events, "PlanOrderFilled", setup.execution.getExecutionId())).hasSize(2);

        List<ConsumerRecord<String, String>> completedEvents = filterEventsByExecutionId(events, "PlanExecutionCompleted", setup.execution.getExecutionId());
        assertThat(completedEvents).hasSize(1);

        JsonNode json = objectMapper.readTree(completedEvents.getFirst().value());
        assertThat(json.get("result").asText()).isEqualTo("FULLY_FILLED");
        assertThat(json.get("filledOrders").asInt()).isEqualTo(2);
        assertThat(json.get("rejectedOrders").asInt()).isEqualTo(0);
    }

    @Test
    void allOrdersRejected_emitsPlanExecutionCompleted_fullyRejected() throws Exception {
        TestSetup setup = createPlanAndExecution();

        sendOrderEvent("OrderFailed",
                new OrderFailedEvent(setup.order1.getOrderId(), "market closed", setup.planId, setup.execution.getExecutionId()));
        Thread.sleep(1000);
        sendOrderEvent("OrderFailed",
                new OrderFailedEvent(setup.order2.getOrderId(), "insufficient funds", setup.planId, setup.execution.getExecutionId()));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            PlanExecution exec = executionRepository.findById(setup.execution.getExecutionId()).orElseThrow();
            assertThat(exec.getResult()).isNotNull();
        });

        List<ConsumerRecord<String, String>> events = consumeFromTopic("ivp-events", 20, Duration.ofSeconds(5));
        assertThat(filterEventsByExecutionId(events, "PlanOrderRejected", setup.execution.getExecutionId())).hasSize(2);

        List<ConsumerRecord<String, String>> completedEvents = filterEventsByExecutionId(events, "PlanExecutionCompleted", setup.execution.getExecutionId());
        assertThat(completedEvents).hasSize(1);

        JsonNode json = objectMapper.readTree(completedEvents.getFirst().value());
        assertThat(json.get("result").asText()).isEqualTo("FULLY_REJECTED");
        assertThat(json.get("filledOrders").asInt()).isEqualTo(0);
        assertThat(json.get("rejectedOrders").asInt()).isEqualTo(2);
    }

    @Test
    void mixedResults_emitsPlanExecutionCompleted_partiallyFilled() throws Exception {
        TestSetup setup = createPlanAndExecution();

        sendOrderEvent("OrderExecuted",
                new OrderExecutedEvent(setup.order1.getOrderId(), setup.planId, setup.execution.getExecutionId()));
        Thread.sleep(1000);
        sendOrderEvent("OrderFailed",
                new OrderFailedEvent(setup.order2.getOrderId(), "insufficient liquidity", setup.planId, setup.execution.getExecutionId()));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            PlanExecution exec = executionRepository.findById(setup.execution.getExecutionId()).orElseThrow();
            assertThat(exec.getResult()).isNotNull();
        });

        List<ConsumerRecord<String, String>> events = consumeFromTopic("ivp-events", 20, Duration.ofSeconds(5));
        assertThat(filterEventsByExecutionId(events, "PlanOrderFilled", setup.execution.getExecutionId())).hasSize(1);
        assertThat(filterEventsByExecutionId(events, "PlanOrderRejected", setup.execution.getExecutionId())).hasSize(1);

        List<ConsumerRecord<String, String>> completedEvents = filterEventsByExecutionId(events, "PlanExecutionCompleted", setup.execution.getExecutionId());
        assertThat(completedEvents).hasSize(1);

        JsonNode json = objectMapper.readTree(completedEvents.getFirst().value());
        assertThat(json.get("result").asText()).isEqualTo("PARTIALLY_FILLED");
        assertThat(json.get("filledOrders").asInt()).isEqualTo(1);
        assertThat(json.get("rejectedOrders").asInt()).isEqualTo(1);
    }

    /**
     * Filter consumed events by eventType and executionId to isolate events for this test.
     */
    private List<ConsumerRecord<String, String>> filterEventsByExecutionId(
            List<ConsumerRecord<String, String>> records, String eventType, UUID executionId) {
        return records.stream()
                .filter(r -> eventType.equals(extractHeader(r, "eventType")))
                .filter(r -> {
                    try {
                        JsonNode json = objectMapper.readTree(r.value());
                        return executionId.toString().equals(json.get("executionId").asText());
                    } catch (Exception e) { return false; }
                })
                .toList();
    }
}

