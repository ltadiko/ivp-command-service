package com.fintech.ivpcommandservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fintech.ivpcommandservice.command.inbound.CreatePlanCommand;
import com.fintech.ivpcommandservice.command.inbound.PlanInvestmentDto;
import com.fintech.ivpcommandservice.command.inbound.ExecutePlanCommand;
import com.fintech.ivpcommandservice.domain.model.ExecutionResult;
import com.fintech.ivpcommandservice.domain.model.ExecutionStatus;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import com.fintech.ivpcommandservice.domain.model.OrderStatus;
import com.fintech.ivpcommandservice.domain.model.PlanExecution;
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

class FullFlowIntegrationTest extends BaseIntegrationTest {

    @Test
    void fullFlow_createPlan_executePlan_orderResults_completion() throws Exception {
        UUID userId = UUID.randomUUID();
        String idempotencyKey = "full-flow-" + UUID.randomUUID();
        LocalDate executionDate = LocalDate.of(2026, 3, 1);

        // ===== Step 1: Create Plan =====
        CreatePlanCommand createPlan = new CreatePlanCommand(
                userId, "Monthly Tech",
                List.of(
                        new PlanInvestmentDto("AAPL", new BigDecimal("100.00")),
                        new PlanInvestmentDto("GOOGL", new BigDecimal("50.00"))
                ),
                15, idempotencyKey
        );
        sendCommand("CreatePlan", createPlan);

        // Wait for plan creation — look for plan by userId
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(planRepository.findAll().stream()
                        .anyMatch(p -> p.getUserId().equals(userId))).isTrue()
        );

        InvestmentPlan plan = planRepository.findAll().stream()
                .filter(p -> p.getUserId().equals(userId))
                .findFirst().orElseThrow();
        UUID planId = plan.getPlanId();

        // Verify PlanCreated event — filter by planId
        List<ConsumerRecord<String, String>> ivpEvents = consumeFromTopic("ivp-events", 10, Duration.ofSeconds(10));
        boolean hasPlanCreated = ivpEvents.stream()
                .anyMatch(r -> {
                    try {
                        return "PlanCreated".equals(extractHeader(r, "eventType"))
                                && planId.toString().equals(objectMapper.readTree(r.value()).get("planId").asText());
                    } catch (Exception e) { return false; }
                });
        assertThat(hasPlanCreated).isTrue();

        // ===== Step 2: Execute Plan =====
        ExecutePlanCommand executePlan = new ExecutePlanCommand(planId, executionDate);
        sendCommand("ExecutePlan", executePlan);

        // Wait for execution creation
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(executionRepository.findAll().stream()
                        .anyMatch(e -> e.getPlanId().equals(planId))).isTrue()
        );

        PlanExecution execution = executionRepository.findAll().stream()
                .filter(e -> e.getPlanId().equals(planId))
                .findFirst().orElseThrow();
        assertThat(execution.getOrders()).hasSize(2);

        // Verify 2 CreateOrder commands on order-commands — filter by planId
        List<ConsumerRecord<String, String>> allOrderCommands = consumeFromTopic("order-commands", 10, Duration.ofSeconds(10));
        List<ConsumerRecord<String, String>> orderCommands = allOrderCommands.stream()
                .filter(r -> {
                    try {
                        return planId.toString().equals(objectMapper.readTree(r.value()).get("planId").asText());
                    } catch (Exception e) { return false; }
                })
                .toList();
        assertThat(orderCommands).hasSize(2);

        // Extract orderIds from the CreateOrder commands
        JsonNode cmd1 = objectMapper.readTree(orderCommands.get(0).value());
        JsonNode cmd2 = objectMapper.readTree(orderCommands.get(1).value());
        UUID orderId1 = UUID.fromString(cmd1.get("orderId").asText());
        UUID orderId2 = UUID.fromString(cmd2.get("orderId").asText());

        // Verify both commands have correct fields
        for (JsonNode cmd : List.of(cmd1, cmd2)) {
            assertThat(cmd.get("userId").asText()).isEqualTo(userId.toString());
            assertThat(cmd.get("orderDirection").asText()).isEqualTo("BUY");
            assertThat(cmd.get("planId").asText()).isEqualTo(planId.toString());
            assertThat(cmd.get("executionId").asText()).isEqualTo(execution.getExecutionId().toString());
        }

        // ===== Step 3: OrderExecuted for first order =====
        sendOrderEvent("OrderExecuted",
                new OrderExecutedEvent(orderId1, planId, execution.getExecutionId()));

        // Wait for order to be filled
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            PlanExecution ex = executionRepository.findById(execution.getExecutionId()).orElseThrow();
            assertThat(ex.findOrderById(orderId1).orElseThrow().getStatus()).isEqualTo(OrderStatus.FILLED);
        });

        // ===== Step 4: OrderFailed for second order =====
        sendOrderEvent("OrderFailed",
                new OrderFailedEvent(orderId2, "insufficient liquidity", planId, execution.getExecutionId()));

        // Wait for completion
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            PlanExecution ex = executionRepository.findById(execution.getExecutionId()).orElseThrow();
            assertThat(ex.getStatus()).isEqualTo(ExecutionStatus.COMPLETED);
        });

        // ===== Verify final DB state =====
        PlanExecution finalExecution = executionRepository.findById(execution.getExecutionId()).orElseThrow();
        assertThat(finalExecution.getResult()).isEqualTo(ExecutionResult.PARTIALLY_FILLED);
        assertThat(finalExecution.findOrderById(orderId1).orElseThrow().getStatus()).isEqualTo(OrderStatus.FILLED);
        assertThat(finalExecution.findOrderById(orderId2).orElseThrow().getStatus()).isEqualTo(OrderStatus.REJECTED);

        // ===== Verify all events on ivp-events =====
        // Consume all events and filter by planId to isolate this test's events
        List<ConsumerRecord<String, String>> allIvpEvents = consumeFromTopic("ivp-events", 20, Duration.ofSeconds(10));
        List<ConsumerRecord<String, String>> thisTestEvents = allIvpEvents.stream()
                .filter(r -> {
                    try {
                        JsonNode json = objectMapper.readTree(r.value());
                        return planId.toString().equals(json.get("planId").asText());
                    } catch (Exception e) { return false; }
                })
                .toList();

        long planCreatedCount = thisTestEvents.stream()
                .filter(r -> "PlanCreated".equals(extractHeader(r, "eventType")))
                .count();
        long filledCount = thisTestEvents.stream()
                .filter(r -> "PlanOrderFilled".equals(extractHeader(r, "eventType")))
                .count();
        long rejectedCount = thisTestEvents.stream()
                .filter(r -> "PlanOrderRejected".equals(extractHeader(r, "eventType")))
                .count();
        long completedCount = thisTestEvents.stream()
                .filter(r -> "PlanExecutionCompleted".equals(extractHeader(r, "eventType")))
                .count();

        assertThat(planCreatedCount).isEqualTo(1);
        assertThat(filledCount).isEqualTo(1);
        assertThat(rejectedCount).isEqualTo(1);
        assertThat(completedCount).isEqualTo(1);

        // Verify PlanExecutionCompleted result
        ConsumerRecord<String, String> completedRecord = thisTestEvents.stream()
                .filter(r -> "PlanExecutionCompleted".equals(extractHeader(r, "eventType")))
                .findFirst()
                .orElseThrow();
        JsonNode completedJson = objectMapper.readTree(completedRecord.value());
        assertThat(completedJson.get("result").asText()).isEqualTo("PARTIALLY_FILLED");
        assertThat(completedJson.get("totalOrders").asInt()).isEqualTo(2);
        assertThat(completedJson.get("filledOrders").asInt()).isEqualTo(1);
        assertThat(completedJson.get("rejectedOrders").asInt()).isEqualTo(1);
    }
}

