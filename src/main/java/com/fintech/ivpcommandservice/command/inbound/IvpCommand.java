package com.fintech.ivpcommandservice.command.inbound;

/**
 * Sealed interface for all inbound IVP commands consumed from the ivp-commands topic.
 * Exhaustive pattern matching in consumers ensures all command types are handled.
 */
public sealed interface IvpCommand permits CreatePlanCommand, ExecutePlanCommand {
}

