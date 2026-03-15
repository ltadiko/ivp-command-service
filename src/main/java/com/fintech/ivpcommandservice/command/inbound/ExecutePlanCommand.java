package com.fintech.ivpcommandservice.command.inbound;

import java.time.LocalDate;
import java.util.UUID;

public record ExecutePlanCommand(
        UUID planId,
        LocalDate executionDate
) implements IvpCommand {
}

