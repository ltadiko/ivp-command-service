package com.fintech.ivpcommandservice.event.inbound;

import java.util.UUID;

public record OrderExecutedEvent(
        UUID orderId,
        UUID planId,       // extended: may be null if Order Domain hasn't adopted the extension
        UUID executionId   // extended: may be null (fallback to findByOrderId lookup)
) implements OrderEvent {
}

