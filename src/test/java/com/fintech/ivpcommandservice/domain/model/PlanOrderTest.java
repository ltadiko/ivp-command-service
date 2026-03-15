package com.fintech.ivpcommandservice.domain.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PlanOrderTest {

    private PlanOrder createPendingOrder() {
        return PlanOrder.create(UUID.randomUUID(), "AAPL", new BigDecimal("100.00"));
    }

    // --- markFilled ---

    @Test
    void markFilled_whenPending_returnsTrue() {
        PlanOrder order = createPendingOrder();

        boolean changed = order.markFilled();

        assertThat(changed).isTrue();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.FILLED);
    }

    @Test
    void markFilled_whenAlreadyFilled_returnsFalse() {
        PlanOrder order = createPendingOrder();
        order.markFilled();

        boolean changed = order.markFilled();

        assertThat(changed).isFalse();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.FILLED);
    }

    @Test
    void markFilled_whenRejected_returnsFalse() {
        PlanOrder order = createPendingOrder();
        order.markRejected("some reason");

        boolean changed = order.markFilled();

        assertThat(changed).isFalse();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.REJECTED);
    }

    // --- markRejected ---

    @Test
    void markRejected_whenPending_returnsTrue() {
        PlanOrder order = createPendingOrder();

        boolean changed = order.markRejected("insufficient liquidity");

        assertThat(changed).isTrue();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.REJECTED);
        assertThat(order.getFailureReason()).isEqualTo("insufficient liquidity");
    }

    @Test
    void markRejected_whenAlreadyFilled_returnsFalse() {
        PlanOrder order = createPendingOrder();
        order.markFilled();

        boolean changed = order.markRejected("reason");

        assertThat(changed).isFalse();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.FILLED);
    }

    @Test
    void markRejected_whenAlreadyRejected_returnsFalse() {
        PlanOrder order = createPendingOrder();
        order.markRejected("first reason");

        boolean changed = order.markRejected("second reason");

        assertThat(changed).isFalse();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.REJECTED);
        assertThat(order.getFailureReason()).isEqualTo("first reason");
    }

    // --- isResolved ---

    @Test
    void isResolved_whenPending_returnsFalse() {
        PlanOrder order = createPendingOrder();
        assertThat(order.isResolved()).isFalse();
    }

    @Test
    void isResolved_whenFilled_returnsTrue() {
        PlanOrder order = createPendingOrder();
        order.markFilled();
        assertThat(order.isResolved()).isTrue();
    }

    @Test
    void isResolved_whenRejected_returnsTrue() {
        PlanOrder order = createPendingOrder();
        order.markRejected("reason");
        assertThat(order.isResolved()).isTrue();
    }
}

