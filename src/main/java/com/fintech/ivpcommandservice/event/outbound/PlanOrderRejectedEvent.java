package com.fintech.ivpcommandservice.event.outbound;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PlanOrderRejectedEvent(
        UUID eventId,
        UUID planId,
        UUID executionId,
        UUID orderId,
        String instrument,
        BigDecimal amount,
        String reason,
        Instant timestamp
) implements IvpEvent {
}

