package com.fintech.ivpcommandservice.command.inbound;

import java.math.BigDecimal;

public record PlanInvestmentDto(String instrument, BigDecimal amount) {
}

