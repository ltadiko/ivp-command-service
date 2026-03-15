package com.fintech.ivpcommandservice.event.outbound;

import com.fintech.ivpcommandservice.domain.model.ExecutionResult;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record PlanExecutionCompletedEvent(
        UUID eventId,
        UUID planId,
        UUID executionId,
        LocalDate executionDate,
        ExecutionResult result,
        int totalOrders,
        int filledOrders,
        int rejectedOrders,
        Instant timestamp
) implements IvpEvent {
}

