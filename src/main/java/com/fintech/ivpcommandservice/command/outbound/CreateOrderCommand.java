package com.fintech.ivpcommandservice.command.outbound;

import java.math.BigDecimal;
import java.util.UUID;

public record CreateOrderCommand(
        UUID orderId,
        UUID userId,
        String instrument,
        BigDecimal amount,
        OrderDirection orderDirection,
        UUID planId,
        UUID executionId
) {
}

