package com.fintech.ivpcommandservice.event.outbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fintech.ivpcommandservice.domain.model.ExecutionResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PlanExecutionCompletedEventTest {

    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Test
    void serialize_containsAllFields() throws Exception {
        PlanExecutionCompletedEvent event = new PlanExecutionCompletedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                LocalDate.of(2026, 3, 1),
                ExecutionResult.PARTIALLY_FILLED,
                2, 1, 1,
                Instant.parse("2026-03-01T10:00:00Z")
        );

        String json = objectMapper.writeValueAsString(event);

        assertThat(json).contains("eventId");
        assertThat(json).contains("planId");
        assertThat(json).contains("executionId");
        assertThat(json).contains("executionDate");
        assertThat(json).contains("result");
        assertThat(json).contains("totalOrders");
        assertThat(json).contains("filledOrders");
        assertThat(json).contains("rejectedOrders");
        assertThat(json).contains("timestamp");
        assertThat(json).contains("2026-03-01");
    }

    @Test
    void executionResult_serializesAsString() throws Exception {
        PlanExecutionCompletedEvent event = new PlanExecutionCompletedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                LocalDate.of(2026, 3, 1),
                ExecutionResult.PARTIALLY_FILLED,
                2, 1, 1,
                Instant.now()
        );

        String json = objectMapper.writeValueAsString(event);

        assertThat(json).contains("\"PARTIALLY_FILLED\"");
    }
}

