package com.fintech.ivpcommandservice.handler;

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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventHandler {

    private final PlanExecutionRepository executionRepository;
    private final IvpEventProducer ivpEventProducer;

    @Transactional
    public void handleOrderExecuted(OrderExecutedEvent event) {
        log.info("Processing OrderExecuted: orderId={}, executionId={}", event.orderId(), event.executionId());

        // 1. Find execution
        PlanExecution execution = findExecution(event.orderId(), event.executionId());
        if (execution == null) {
            log.warn("No execution found for orderId={}, skipping", event.orderId());
            return;
        }

        // 2. Find order
        Optional<PlanOrder> orderOpt = execution.findOrderById(event.orderId());
        if (orderOpt.isEmpty()) {
            log.warn("No order found with orderId={} in execution={}", event.orderId(), execution.getExecutionId());
            return;
        }

        PlanOrder order = orderOpt.get();

        // 3. Mark filled (idempotent)
        boolean changed = order.markFilled();
        if (!changed) {
            log.info("Order {} already processed (status={}), skipping", event.orderId(), order.getStatus());
            return;
        }

        // 4. Persist
        executionRepository.save(execution);

        log.info("Order {} filled in execution {}", event.orderId(), execution.getExecutionId());

        // 5. Emit PlanOrderFilled
        ivpEventProducer.publishPlanOrderFilled(new PlanOrderFilledEvent(
                UUID.randomUUID(),
                execution.getPlanId(),
                execution.getExecutionId(),
                order.getOrderId(),
                order.getInstrument(),
                order.getAmount(),
                Instant.now()
        ));

        // 6. Check completion
        checkAndCompleteExecution(execution);
    }

    @Transactional
    public void handleOrderFailed(OrderFailedEvent event) {
        log.info("Processing OrderFailed: orderId={}, executionId={}, reason='{}'",
                event.orderId(), event.executionId(), event.reason());

        // 1. Find execution
        PlanExecution execution = findExecution(event.orderId(), event.executionId());
        if (execution == null) {
            log.warn("No execution found for orderId={}, skipping", event.orderId());
            return;
        }

        // 2. Find order
        Optional<PlanOrder> orderOpt = execution.findOrderById(event.orderId());
        if (orderOpt.isEmpty()) {
            log.warn("No order found with orderId={} in execution={}", event.orderId(), execution.getExecutionId());
            return;
        }

        PlanOrder order = orderOpt.get();

        // 3. Mark rejected (idempotent)
        boolean changed = order.markRejected(event.reason());
        if (!changed) {
            log.info("Order {} already processed (status={}), skipping", event.orderId(), order.getStatus());
            return;
        }

        // 4. Persist
        executionRepository.save(execution);

        log.info("Order {} rejected in execution {}: {}", event.orderId(), execution.getExecutionId(), event.reason());

        // 5. Emit PlanOrderRejected
        ivpEventProducer.publishPlanOrderRejected(new PlanOrderRejectedEvent(
                UUID.randomUUID(),
                execution.getPlanId(),
                execution.getExecutionId(),
                order.getOrderId(),
                order.getInstrument(),
                order.getAmount(),
                event.reason(),
                Instant.now()
        ));

        // 6. Check completion
        checkAndCompleteExecution(execution);
    }

    private void checkAndCompleteExecution(PlanExecution execution) {
        if (!execution.allOrdersResolved()) {
            long resolved = execution.getOrders().stream().filter(PlanOrder::isResolved).count();
            log.info("Execution {} not yet complete: {}/{} orders resolved",
                    execution.getExecutionId(), resolved, execution.getOrders().size());
            return;
        }

        boolean completed = execution.complete();
        if (!completed) {
            log.info("Execution {} already completed, skipping", execution.getExecutionId());
            return;
        }

        executionRepository.save(execution);

        long filledCount = execution.getOrders().stream()
                .filter(o -> o.getStatus() == OrderStatus.FILLED)
                .count();
        long rejectedCount = execution.getOrders().stream()
                .filter(o -> o.getStatus() == OrderStatus.REJECTED)
                .count();

        log.info("Execution {} completed: result={}, filled={}, rejected={}",
                execution.getExecutionId(), execution.getResult(), filledCount, rejectedCount);

        ivpEventProducer.publishPlanExecutionCompleted(new PlanExecutionCompletedEvent(
                UUID.randomUUID(),
                execution.getPlanId(),
                execution.getExecutionId(),
                execution.getExecutionDate(),
                execution.getResult(),
                execution.getOrders().size(),
                (int) filledCount,
                (int) rejectedCount,
                Instant.now()
        ));
    }

    private PlanExecution findExecution(UUID orderId, UUID executionId) {
        // Primary: direct lookup by executionId (from extended contract)
        if (executionId != null) {
            Optional<PlanExecution> byId = executionRepository.findById(executionId);
            if (byId.isPresent()) {
                return byId.get();
            }
            log.warn("ExecutionId {} provided but not found, falling back to orderId lookup", executionId);
        }
        // Fallback: JOIN query by orderId
        log.debug("Looking up execution by orderId={}", orderId);
        return executionRepository.findByOrderId(orderId).orElse(null);
    }
}

