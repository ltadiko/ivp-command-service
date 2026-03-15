package com.fintech.ivpcommandservice.event.outbound;

/**
 * Sealed interface for all outbound IVP events published to the ivp-events topic.
 * Exhaustive pattern matching ensures all event types are handled in serialization.
 */
public sealed interface IvpEvent
        permits PlanCreatedEvent, PlanOrderFilledEvent,
                PlanOrderRejectedEvent, PlanExecutionCompletedEvent {
}

