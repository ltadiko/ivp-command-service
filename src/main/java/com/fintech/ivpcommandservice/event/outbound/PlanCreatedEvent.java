package com.fintech.ivpcommandservice.event.outbound;

import com.fintech.ivpcommandservice.command.inbound.PlanInvestmentDto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record PlanCreatedEvent(
        UUID eventId,
        UUID planId,
        UUID userId,
        String name,
        List<PlanInvestmentDto> investments,
        int executionDay,
        Instant timestamp
) implements IvpEvent {
}

