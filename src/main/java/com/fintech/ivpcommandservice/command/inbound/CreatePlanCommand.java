package com.fintech.ivpcommandservice.command.inbound;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.UUID;

public record CreatePlanCommand(
        UUID userId,
        String name,
        List<PlanInvestmentDto> investments,
        int executionDay,
        @JsonProperty("idempotencyKey") String idempotencyKey
) implements IvpCommand {
}

