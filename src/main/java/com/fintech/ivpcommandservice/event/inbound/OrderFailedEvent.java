package com.fintech.ivpcommandservice.event.inbound;

import java.util.UUID;

public record OrderFailedEvent(
        UUID orderId,
        String reason,
        UUID planId,       // extended: may be null
        UUID executionId   // extended: may be null
) implements OrderEvent {
}

