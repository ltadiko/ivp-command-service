package com.fintech.ivpcommandservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fintech.ivpcommandservice.command.inbound.ExecutePlanCommand;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import com.fintech.ivpcommandservice.domain.model.PlanExecution;
import com.fintech.ivpcommandservice.domain.model.PlanInvestment;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class ExecutePlanIntegrationTest extends BaseIntegrationTest {

    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 3, 1);

    private InvestmentPlan createAndSavePlan() {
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
        return planRepository.save(plan);
    }

    @Test
    void executePlan_happyPath_createsOrdersAndEmitsCreateCommands() throws Exception {
        InvestmentPlan plan = createAndSavePlan();
        UUID planId = plan.getPlanId();
        UUID userId = plan.getUserId();

        ExecutePlanCommand command = new ExecutePlanCommand(planId, EXECUTION_DATE);
        sendCommand("ExecutePlan", command);

        // Wait for DB persistence
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(executionRepository.findAll().stream()
                        .anyMatch(e -> e.getPlanId().equals(planId))).isTrue()
        );

        // Verify DB
        PlanExecution execution = executionRepository.findAll().stream()
                .filter(e -> e.getPlanId().equals(planId))
                .findFirst().orElseThrow();
        assertThat(execution.getExecutionDate()).isEqualTo(EXECUTION_DATE);
        assertThat(execution.getOrders()).hasSize(2);

        // Verify Kafka: 2 CreateOrder commands — filter by planId
        List<ConsumerRecord<String, String>> allCommands = consumeFromTopic("order-commands", 2, Duration.ofSeconds(10));
        List<ConsumerRecord<String, String>> commands = allCommands.stream()
                .filter(r -> {
                    try {
                        JsonNode json = objectMapper.readTree(r.value());
                        return planId.toString().equals(json.get("planId").asText());
                    } catch (Exception e) { return false; }
                })
                .toList();
        assertThat(commands).hasSize(2);

        for (ConsumerRecord<String, String> record : commands) {
            assertThat(extractHeader(record, "commandType")).isEqualTo("CreateOrder");
            JsonNode json = objectMapper.readTree(record.value());
            assertThat(json.get("userId").asText()).isEqualTo(userId.toString());
            assertThat(json.get("orderDirection").asText()).isEqualTo("BUY");
            assertThat(json.get("planId").asText()).isEqualTo(planId.toString());
        }
    }

    @Test
    void executePlan_unknownPlan_noExecutionCreated() throws Exception {
        UUID unknownPlanId = UUID.randomUUID();
        ExecutePlanCommand command = new ExecutePlanCommand(unknownPlanId, EXECUTION_DATE);

        long countBefore = executionRepository.count();
        sendCommand("ExecutePlan", command);

        Thread.sleep(3000);

        assertThat(executionRepository.count()).isEqualTo(countBefore);
    }

    @Test
    void executePlan_duplicateDate_idempotent_onlyOneExecution() throws Exception {
        InvestmentPlan plan = createAndSavePlan();
        UUID planId = plan.getPlanId();

        ExecutePlanCommand command = new ExecutePlanCommand(planId, EXECUTION_DATE);

        // Send same command twice
        sendCommand("ExecutePlan", command);
        sendCommand("ExecutePlan", command);

        // Wait for first to be processed
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(executionRepository.findAll().stream()
                        .anyMatch(e -> e.getPlanId().equals(planId))).isTrue()
        );

        // Give time for second message to be processed
        Thread.sleep(2000);

        // Exactly 1 execution for this plan in DB
        long execCount = executionRepository.findAll().stream()
                .filter(e -> e.getPlanId().equals(planId))
                .count();
        assertThat(execCount).isEqualTo(1);
    }
}

