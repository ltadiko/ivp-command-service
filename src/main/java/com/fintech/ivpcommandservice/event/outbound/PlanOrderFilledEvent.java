package com.fintech.ivpcommandservice.event.outbound;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PlanOrderFilledEvent(
        UUID eventId,
        UUID planId,
        UUID executionId,
        UUID orderId,
        String instrument,
        BigDecimal amount,
        Instant timestamp
) implements IvpEvent {
}

