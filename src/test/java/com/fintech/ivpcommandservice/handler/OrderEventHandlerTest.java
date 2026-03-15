package com.fintech.ivpcommandservice.handler;

import com.fintech.ivpcommandservice.domain.model.ExecutionResult;
import com.fintech.ivpcommandservice.domain.model.OrderStatus;
import com.fintech.ivpcommandservice.domain.model.PlanExecution;
import com.fintech.ivpcommandservice.domain.model.PlanOrder;
import com.fintech.ivpcommandservice.domain.repository.PlanExecutionRepository;
import com.fintech.ivpcommandservice.event.inbound.OrderExecutedEvent;
import com.fintech.ivpcommandservice.event.inbound.OrderFailedEvent;
import com.fintech.ivpcommandservice.event.outbound.PlanExecutionCompletedEvent;
import com.fintech.ivpcommandservice.event.outbound.PlanOrderFilledEvent;
import com.fintech.ivpcommandservice.event.outbound.PlanOrderRejectedEvent;
import com.fintech.ivpcommandservice.kafka.producer.IvpEventProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderEventHandlerTest {

    @Mock
    private PlanExecutionRepository executionRepository;

    @Mock
    private IvpEventProducer ivpEventProducer;

    @InjectMocks
    private OrderEventHandler handler;

    private static final UUID PLAN_ID = UUID.randomUUID();
    private static final UUID EXECUTION_ID = UUID.randomUUID();
    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 3, 1);

    private PlanExecution createExecution(PlanOrder... orders) {
        PlanExecution execution = PlanExecution.create(EXECUTION_ID, PLAN_ID, EXECUTION_DATE);
        for (PlanOrder order : orders) {
            execution.addOrder(order);
        }
        return execution;
    }

    private PlanOrder pendingOrder() {
        return PlanOrder.create(UUID.randomUUID(), "AAPL", new BigDecimal("100.00"));
    }

    private PlanOrder filledOrder() {
        PlanOrder order = PlanOrder.create(UUID.randomUUID(), "AAPL", new BigDecimal("100.00"));
        order.markFilled();
        return order;
    }

    private PlanOrder rejectedOrder() {
        PlanOrder order = PlanOrder.create(UUID.randomUUID(), "GOOGL", new BigDecimal("50.00"));
        order.markRejected("insufficient liquidity");
        return order;
    }

    // ========== OrderExecuted tests ==========

    @Test
    void handleOrderExecuted_validOrder_marksFilledAndEmitsEvent() {
        PlanOrder o1 = pendingOrder();
        PlanOrder o2 = pendingOrder();
        PlanExecution execution = createExecution(o1, o2);

        when(executionRepository.findByOrderId(o1.getOrderId())).thenReturn(Optional.of(execution));

        handler.handleOrderExecuted(new OrderExecutedEvent(o1.getOrderId(), null, null));

        assertThat(o1.getStatus()).isEqualTo(OrderStatus.FILLED);
        verify(executionRepository).save(execution);

        ArgumentCaptor<PlanOrderFilledEvent> captor = ArgumentCaptor.forClass(PlanOrderFilledEvent.class);
        verify(ivpEventProducer).publishPlanOrderFilled(captor.capture());
        assertThat(captor.getValue().orderId()).isEqualTo(o1.getOrderId());
        assertThat(captor.getValue().planId()).isEqualTo(PLAN_ID);

        // Not the last order — no completion event
        verify(ivpEventProducer, never()).publishPlanExecutionCompleted(any());
    }

    @Test
    void handleOrderExecuted_lastOrder_triggersCompletion() {
        PlanOrder o1 = filledOrder();
        PlanOrder o2 = pendingOrder();
        PlanExecution execution = createExecution(o1, o2);

        when(executionRepository.findByOrderId(o2.getOrderId())).thenReturn(Optional.of(execution));

        handler.handleOrderExecuted(new OrderExecutedEvent(o2.getOrderId(), null, null));

        assertThat(o2.getStatus()).isEqualTo(OrderStatus.FILLED);
        verify(ivpEventProducer).publishPlanOrderFilled(any());

        ArgumentCaptor<PlanExecutionCompletedEvent> captor = ArgumentCaptor.forClass(PlanExecutionCompletedEvent.class);
        verify(ivpEventProducer).publishPlanExecutionCompleted(captor.capture());
        assertThat(captor.getValue().result()).isEqualTo(ExecutionResult.FULLY_FILLED);
        assertThat(captor.getValue().filledOrders()).isEqualTo(2);
        assertThat(captor.getValue().rejectedOrders()).isEqualTo(0);
    }

    @Test
    void handleOrderExecuted_duplicateEvent_skips() {
        PlanOrder o1 = filledOrder();
        PlanExecution execution = createExecution(o1);

        when(executionRepository.findByOrderId(o1.getOrderId())).thenReturn(Optional.of(execution));

        handler.handleOrderExecuted(new OrderExecutedEvent(o1.getOrderId(), null, null));

        verify(executionRepository, never()).save(any());
        verify(ivpEventProducer, never()).publishPlanOrderFilled(any());
    }

    @Test
    void handleOrderExecuted_unknownExecution_skips() {
        UUID unknownOrderId = UUID.randomUUID();
        when(executionRepository.findByOrderId(unknownOrderId)).thenReturn(Optional.empty());

        handler.handleOrderExecuted(new OrderExecutedEvent(unknownOrderId, null, null));

        verify(executionRepository, never()).save(any());
        verify(ivpEventProducer, never()).publishPlanOrderFilled(any());
    }

    @Test
    void handleOrderExecuted_unknownOrderInExecution_skips() {
        PlanOrder o1 = pendingOrder();
        PlanExecution execution = createExecution(o1);
        UUID wrongOrderId = UUID.randomUUID();

        // findByOrderId returns execution, but the specific orderId won't be found in it
        when(executionRepository.findByOrderId(wrongOrderId)).thenReturn(Optional.of(execution));

        handler.handleOrderExecuted(new OrderExecutedEvent(wrongOrderId, null, null));

        verify(executionRepository, never()).save(any());
        verify(ivpEventProducer, never()).publishPlanOrderFilled(any());
    }

    @Test
    void handleOrderExecuted_withExecutionId_usesDirectLookup() {
        PlanOrder o1 = pendingOrder();
        PlanOrder o2 = pendingOrder(); // second order so completion doesn't trigger
        PlanExecution execution = createExecution(o1, o2);

        when(executionRepository.findById(EXECUTION_ID)).thenReturn(Optional.of(execution));

        handler.handleOrderExecuted(new OrderExecutedEvent(o1.getOrderId(), PLAN_ID, EXECUTION_ID));

        assertThat(o1.getStatus()).isEqualTo(OrderStatus.FILLED);
        verify(executionRepository).save(execution);
        verify(ivpEventProducer).publishPlanOrderFilled(any());
        // Should NOT fall back to findByOrderId
        verify(executionRepository, never()).findByOrderId(any());
    }

    // ========== OrderFailed tests ==========

    @Test
    void handleOrderFailed_validOrder_marksRejectedAndEmitsEvent() {
        PlanOrder o1 = pendingOrder();
        PlanExecution execution = createExecution(o1, pendingOrder());

        when(executionRepository.findByOrderId(o1.getOrderId())).thenReturn(Optional.of(execution));

        handler.handleOrderFailed(new OrderFailedEvent(o1.getOrderId(), "insufficient liquidity", null, null));

        assertThat(o1.getStatus()).isEqualTo(OrderStatus.REJECTED);
        verify(executionRepository).save(execution);

        ArgumentCaptor<PlanOrderRejectedEvent> captor = ArgumentCaptor.forClass(PlanOrderRejectedEvent.class);
        verify(ivpEventProducer).publishPlanOrderRejected(captor.capture());
        assertThat(captor.getValue().orderId()).isEqualTo(o1.getOrderId());
        assertThat(captor.getValue().reason()).isEqualTo("insufficient liquidity");
    }

    @Test
    void handleOrderFailed_lastOrder_triggersCompletion_fullyRejected() {
        PlanOrder o1 = rejectedOrder();
        PlanOrder o2 = pendingOrder();
        PlanExecution execution = createExecution(o1, o2);

        when(executionRepository.findByOrderId(o2.getOrderId())).thenReturn(Optional.of(execution));

        handler.handleOrderFailed(new OrderFailedEvent(o2.getOrderId(), "market closed", null, null));

        ArgumentCaptor<PlanExecutionCompletedEvent> captor = ArgumentCaptor.forClass(PlanExecutionCompletedEvent.class);
        verify(ivpEventProducer).publishPlanExecutionCompleted(captor.capture());
        assertThat(captor.getValue().result()).isEqualTo(ExecutionResult.FULLY_REJECTED);
        assertThat(captor.getValue().filledOrders()).isEqualTo(0);
        assertThat(captor.getValue().rejectedOrders()).isEqualTo(2);
    }

    @Test
    void handleOrderFailed_lastOrder_triggersCompletion_partiallyFilled() {
        PlanOrder o1 = filledOrder();
        PlanOrder o2 = pendingOrder();
        PlanExecution execution = createExecution(o1, o2);

        when(executionRepository.findByOrderId(o2.getOrderId())).thenReturn(Optional.of(execution));

        handler.handleOrderFailed(new OrderFailedEvent(o2.getOrderId(), "insufficient liquidity", null, null));

        ArgumentCaptor<PlanExecutionCompletedEvent> captor = ArgumentCaptor.forClass(PlanExecutionCompletedEvent.class);
        verify(ivpEventProducer).publishPlanExecutionCompleted(captor.capture());
        assertThat(captor.getValue().result()).isEqualTo(ExecutionResult.PARTIALLY_FILLED);
        assertThat(captor.getValue().filledOrders()).isEqualTo(1);
        assertThat(captor.getValue().rejectedOrders()).isEqualTo(1);
    }

    @Test
    void handleOrderFailed_duplicateEvent_skips() {
        PlanOrder o1 = rejectedOrder();
        PlanExecution execution = createExecution(o1);

        when(executionRepository.findByOrderId(o1.getOrderId())).thenReturn(Optional.of(execution));

        handler.handleOrderFailed(new OrderFailedEvent(o1.getOrderId(), "reason", null, null));

        verify(executionRepository, never()).save(any());
        verify(ivpEventProducer, never()).publishPlanOrderRejected(any());
    }

    @Test
    void handleOrderFailed_unknownExecution_skips() {
        UUID unknownOrderId = UUID.randomUUID();
        when(executionRepository.findByOrderId(unknownOrderId)).thenReturn(Optional.empty());

        handler.handleOrderFailed(new OrderFailedEvent(unknownOrderId, "reason", null, null));

        verify(executionRepository, never()).save(any());
        verify(ivpEventProducer, never()).publishPlanOrderRejected(any());
    }
}

