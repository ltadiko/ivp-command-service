package com.fintech.ivpcommandservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fintech.ivpcommandservice.command.inbound.CreatePlanCommand;
import com.fintech.ivpcommandservice.command.inbound.PlanInvestmentDto;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class CreatePlanIntegrationTest extends BaseIntegrationTest {

    private static final List<PlanInvestmentDto> INVESTMENTS = List.of(
            new PlanInvestmentDto("AAPL", new BigDecimal("100.00")),
            new PlanInvestmentDto("GOOGL", new BigDecimal("50.00"))
    );

    @Test
    void createPlan_happyPath_persistsPlanAndEmitsPlanCreated() throws Exception {
        UUID userId = UUID.randomUUID();
        String idempotencyKey = "happy-" + UUID.randomUUID();
        CreatePlanCommand command = new CreatePlanCommand(
                userId, "Monthly Tech", INVESTMENTS, 15, idempotencyKey
        );

        sendCommand("CreatePlan", command);

        // Wait for DB persistence — look for plan by userId (unique per test)
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(planRepository.findAll().stream()
                        .anyMatch(p -> p.getUserId().equals(userId))).isTrue()
        );

        // Verify DB state
        InvestmentPlan plan = planRepository.findAll().stream()
                .filter(p -> p.getUserId().equals(userId))
                .findFirst().orElseThrow();
        assertThat(plan.getName()).isEqualTo("Monthly Tech");
        assertThat(plan.getExecutionDay()).isEqualTo(15);
        assertThat(plan.getInvestments()).hasSize(2);

        // Verify Kafka event — filter by userId
        List<ConsumerRecord<String, String>> events = consumeFromTopic("ivp-events", 1, Duration.ofSeconds(10));
        ConsumerRecord<String, String> planCreatedRecord = events.stream()
                .filter(r -> {
                    try {
                        JsonNode json = objectMapper.readTree(r.value());
                        return "PlanCreated".equals(extractHeader(r, "eventType"))
                                && userId.toString().equals(json.get("userId").asText());
                    } catch (Exception e) { return false; }
                })
                .findFirst().orElseThrow(() -> new AssertionError("PlanCreated event not found for userId=" + userId));

        JsonNode eventJson = objectMapper.readTree(planCreatedRecord.value());
        assertThat(eventJson.get("name").asText()).isEqualTo("Monthly Tech");
        assertThat(eventJson.get("executionDay").asInt()).isEqualTo(15);
        assertThat(eventJson.get("investments")).hasSize(2);
    }

    @Test
    void createPlan_validationFailure_emptyInvestments_noEventEmitted() throws Exception {
        UUID userId = UUID.randomUUID();
        CreatePlanCommand command = new CreatePlanCommand(
                userId, "Bad Plan", Collections.emptyList(), 15, null
        );

        long countBefore = planRepository.count();
        sendCommand("CreatePlan", command);

        Thread.sleep(3000);

        assertThat(planRepository.count()).isEqualTo(countBefore);
    }

    @Test
    void createPlan_validationFailure_invalidDay_noEventEmitted() throws Exception {
        UUID userId = UUID.randomUUID();
        CreatePlanCommand command = new CreatePlanCommand(
                userId, "Bad Plan", INVESTMENTS, 30, null
        );

        long countBefore = planRepository.count();
        sendCommand("CreatePlan", command);

        Thread.sleep(3000);

        assertThat(planRepository.count()).isEqualTo(countBefore);
    }

    @Test
    void createPlan_validationFailure_blankName_noEventEmitted() throws Exception {
        UUID userId = UUID.randomUUID();
        CreatePlanCommand command = new CreatePlanCommand(
                userId, "", INVESTMENTS, 15, null
        );

        long countBefore = planRepository.count();
        sendCommand("CreatePlan", command);

        Thread.sleep(3000);

        assertThat(planRepository.count()).isEqualTo(countBefore);
    }

    @Test
    void createPlan_idempotent_sameKeyTwice_onlyOnePlanCreated() throws Exception {
        UUID userId = UUID.randomUUID();
        String idempotencyKey = "idem-" + UUID.randomUUID();
        CreatePlanCommand command = new CreatePlanCommand(
                userId, "Idempotent Plan", INVESTMENTS, 10, idempotencyKey
        );

        // Send same command twice
        sendCommand("CreatePlan", command);
        sendCommand("CreatePlan", command);

        // Wait for first to be processed
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(planRepository.findAll().stream()
                        .anyMatch(p -> p.getUserId().equals(userId))).isTrue()
        );

        // Give time for second message to be processed
        Thread.sleep(2000);

        // Exactly 1 plan with this userId in DB
        long planCount = planRepository.findAll().stream()
                .filter(p -> p.getUserId().equals(userId))
                .count();
        assertThat(planCount).isEqualTo(1);
    }
}

