package com.fintech.ivpcommandservice.domain.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PlanExecutionTest {

    private static final UUID PLAN_ID = UUID.randomUUID();
    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 3, 1);

    private PlanExecution createExecution() {
        return PlanExecution.create(UUID.randomUUID(), PLAN_ID, EXECUTION_DATE);
    }

    private PlanOrder createOrder(String instrument) {
        return PlanOrder.create(UUID.randomUUID(), instrument, new BigDecimal("100.00"));
    }

    // --- allOrdersResolved ---

    @Test
    void allOrdersResolved_noOrders_returnsTrue() {
        PlanExecution execution = createExecution();
        assertThat(execution.allOrdersResolved()).isTrue();
    }

    @Test
    void allOrdersResolved_allPending_returnsFalse() {
        PlanExecution execution = createExecution();
        execution.addOrder(createOrder("AAPL"));
        execution.addOrder(createOrder("GOOGL"));

        assertThat(execution.allOrdersResolved()).isFalse();
    }

    @Test
    void allOrdersResolved_onePendingOneFilled_returnsFalse() {
        PlanExecution execution = createExecution();
        PlanOrder order1 = createOrder("AAPL");
        PlanOrder order2 = createOrder("GOOGL");
        order1.markFilled();
        execution.addOrder(order1);
        execution.addOrder(order2);

        assertThat(execution.allOrdersResolved()).isFalse();
    }

    @Test
    void allOrdersResolved_allFilled_returnsTrue() {
        PlanExecution execution = createExecution();
        PlanOrder order1 = createOrder("AAPL");
        PlanOrder order2 = createOrder("GOOGL");
        order1.markFilled();
        order2.markFilled();
        execution.addOrder(order1);
        execution.addOrder(order2);

        assertThat(execution.allOrdersResolved()).isTrue();
    }

    @Test
    void allOrdersResolved_mixedFilledRejected_returnsTrue() {
        PlanExecution execution = createExecution();
        PlanOrder order1 = createOrder("AAPL");
        PlanOrder order2 = createOrder("GOOGL");
        order1.markFilled();
        order2.markRejected("reason");
        execution.addOrder(order1);
        execution.addOrder(order2);

        assertThat(execution.allOrdersResolved()).isTrue();
    }

    // --- computeResult ---

    @Test
    void computeResult_allFilled_returnsFullyFilled() {
        PlanExecution execution = createExecution();
        PlanOrder order1 = createOrder("AAPL");
        PlanOrder order2 = createOrder("GOOGL");
        order1.markFilled();
        order2.markFilled();
        execution.addOrder(order1);
        execution.addOrder(order2);

        assertThat(execution.computeResult()).isEqualTo(ExecutionResult.FULLY_FILLED);
    }

    @Test
    void computeResult_allRejected_returnsFullyRejected() {
        PlanExecution execution = createExecution();
        PlanOrder order1 = createOrder("AAPL");
        PlanOrder order2 = createOrder("GOOGL");
        order1.markRejected("reason1");
        order2.markRejected("reason2");
        execution.addOrder(order1);
        execution.addOrder(order2);

        assertThat(execution.computeResult()).isEqualTo(ExecutionResult.FULLY_REJECTED);
    }

    @Test
    void computeResult_mixed_returnsPartiallyFilled() {
        PlanExecution execution = createExecution();
        PlanOrder order1 = createOrder("AAPL");
        PlanOrder order2 = createOrder("GOOGL");
        order1.markFilled();
        order2.markRejected("reason");
        execution.addOrder(order1);
        execution.addOrder(order2);

        assertThat(execution.computeResult()).isEqualTo(ExecutionResult.PARTIALLY_FILLED);
    }

    // --- complete ---

    @Test
    void complete_whenPending_returnsTrue() {
        PlanExecution execution = createExecution();
        PlanOrder order = createOrder("AAPL");
        order.markFilled();
        execution.addOrder(order);

        boolean changed = execution.complete();

        assertThat(changed).isTrue();
        assertThat(execution.getStatus()).isEqualTo(ExecutionStatus.COMPLETED);
        assertThat(execution.getResult()).isEqualTo(ExecutionResult.FULLY_FILLED);
    }

    @Test
    void complete_whenAlreadyCompleted_returnsFalse() {
        PlanExecution execution = createExecution();
        PlanOrder order = createOrder("AAPL");
        order.markFilled();
        execution.addOrder(order);
        execution.complete();

        boolean changed = execution.complete();

        assertThat(changed).isFalse();
        assertThat(execution.getStatus()).isEqualTo(ExecutionStatus.COMPLETED);
    }

    // --- findOrderById ---

    @Test
    void findOrderById_exists_returnsOrder() {
        PlanExecution execution = createExecution();
        PlanOrder order = createOrder("AAPL");
        execution.addOrder(order);

        assertThat(execution.findOrderById(order.getOrderId())).isPresent();
        assertThat(execution.findOrderById(order.getOrderId()))
                .hasValueSatisfying(o -> assertThat(o.getInstrument()).isEqualTo("AAPL"));
    }

    @Test
    void findOrderById_notExists_returnsEmpty() {
        PlanExecution execution = createExecution();
        execution.addOrder(createOrder("AAPL"));

        assertThat(execution.findOrderById(UUID.randomUUID())).isEmpty();
    }
}

