package com.fintech.ivpcommandservice.handler;

import com.fintech.ivpcommandservice.command.inbound.ExecutePlanCommand;
import com.fintech.ivpcommandservice.command.outbound.CreateOrderCommand;
import com.fintech.ivpcommandservice.command.outbound.OrderDirection;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import com.fintech.ivpcommandservice.domain.model.PlanExecution;
import com.fintech.ivpcommandservice.domain.model.PlanInvestment;
import com.fintech.ivpcommandservice.domain.model.PlanOrder;
import com.fintech.ivpcommandservice.domain.repository.InvestmentPlanRepository;
import com.fintech.ivpcommandservice.domain.repository.PlanExecutionRepository;
import com.fintech.ivpcommandservice.exception.PlanNotFoundException;
import com.fintech.ivpcommandservice.kafka.producer.OrderCommandProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class ExecutePlanCommandHandler {

    private final InvestmentPlanRepository planRepository;
    private final PlanExecutionRepository executionRepository;
    private final OrderCommandProducer orderCommandProducer;

    @Transactional
    public void handle(ExecutePlanCommand command) {
        log.info("Processing ExecutePlan: planId={}, executionDate={}", command.planId(), command.executionDate());

        // 1. Lookup plan
        InvestmentPlan plan = planRepository.findById(command.planId())
                .orElseThrow(() -> new PlanNotFoundException(command.planId()));

        // 2. Idempotency check: no duplicate execution for same date
        if (executionRepository.existsByPlanIdAndExecutionDate(command.planId(), command.executionDate())) {
            log.info("Execution already exists for plan={} date={}, skipping (idempotent)",
                    command.planId(), command.executionDate());
            return;
        }

        // 3. Create execution + orders
        PlanExecution execution = PlanExecution.create(
                UUID.randomUUID(), plan.getPlanId(), command.executionDate()
        );

        for (PlanInvestment investment : plan.getInvestments()) {
            PlanOrder order = PlanOrder.create(
                    UUID.randomUUID(), investment.getInstrument(), investment.getAmount()
            );
            execution.addOrder(order);
        }

        // 4. Persist
        executionRepository.save(execution);

        log.info("Created execution: executionId={}, planId={}, date={}, orders={}",
                execution.getExecutionId(), plan.getPlanId(),
                command.executionDate(), execution.getOrders().size());

        // 5. Emit CreateOrder commands
        publishOrders(execution, plan);
    }


    private void publishOrders(PlanExecution execution, InvestmentPlan plan) {
        for (PlanOrder order : execution.getOrders()) {
            CreateOrderCommand cmd = new CreateOrderCommand(
                    order.getOrderId(),
                    plan.getUserId(),
                    order.getInstrument(),
                    order.getAmount(),
                    OrderDirection.BUY,
                    plan.getPlanId(),
                    execution.getExecutionId()
            );
            log.info("Publishing CreateOrder: orderId={}, instrument={}, amount={}, executionId={}",
                    order.getOrderId(), order.getInstrument(), order.getAmount(), execution.getExecutionId());
            orderCommandProducer.publishCreateOrder(cmd);
        }
    }
}

