package com.fintech.ivpcommandservice.event.inbound;

/**
 * Sealed interface for all inbound order events consumed from the order-events topic.
 * Exhaustive pattern matching in consumers ensures all event types are handled.
 */
public sealed interface OrderEvent permits OrderExecutedEvent, OrderFailedEvent {
}

