package com.fintech.ivpcommandservice.command.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class CreatePlanCommandTest {

    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
    }

    @Test
    void deserialize_validJson_succeeds() throws Exception {
        String json = """
                {
                    "userId": "550e8400-e29b-41d4-a716-446655440000",
                    "name": "Monthly Tech Portfolio",
                    "investments": [
                        {"instrument": "AAPL", "amount": 100.00},
                        {"instrument": "GOOGL", "amount": 50.00}
                    ],
                    "executionDay": 15
                }
                """;

        CreatePlanCommand command = objectMapper.readValue(json, CreatePlanCommand.class);

        assertThat(command.userId()).isEqualTo(UUID.fromString("550e8400-e29b-41d4-a716-446655440000"));
        assertThat(command.name()).isEqualTo("Monthly Tech Portfolio");
        assertThat(command.investments()).hasSize(2);
        assertThat(command.investments().getFirst().instrument()).isEqualTo("AAPL");
        assertThat(command.investments().getFirst().amount()).isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(command.investments().get(1).instrument()).isEqualTo("GOOGL");
        assertThat(command.executionDay()).isEqualTo(15);
        assertThat(command.idempotencyKey()).isNull();
    }

    @Test
    void deserialize_withIdempotencyKey_succeeds() throws Exception {
        String json = """
                {
                    "userId": "550e8400-e29b-41d4-a716-446655440000",
                    "name": "Test Plan",
                    "investments": [{"instrument": "AAPL", "amount": 100}],
                    "executionDay": 1,
                    "idempotencyKey": "unique-key-123"
                }
                """;

        CreatePlanCommand command = objectMapper.readValue(json, CreatePlanCommand.class);

        assertThat(command.idempotencyKey()).isEqualTo("unique-key-123");
    }

    @Test
    void deserialize_withoutIdempotencyKey_defaultsNull() throws Exception {
        String json = """
                {
                    "userId": "550e8400-e29b-41d4-a716-446655440000",
                    "name": "Test Plan",
                    "investments": [{"instrument": "AAPL", "amount": 100}],
                    "executionDay": 1
                }
                """;

        CreatePlanCommand command = objectMapper.readValue(json, CreatePlanCommand.class);

        assertThat(command.idempotencyKey()).isNull();
    }
}

