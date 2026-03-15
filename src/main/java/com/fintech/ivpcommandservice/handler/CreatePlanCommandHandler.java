package com.fintech.ivpcommandservice.handler;

import com.fintech.ivpcommandservice.command.inbound.CreatePlanCommand;
import com.fintech.ivpcommandservice.command.inbound.PlanInvestmentDto;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import com.fintech.ivpcommandservice.domain.model.PlanInvestment;
import com.fintech.ivpcommandservice.domain.repository.InvestmentPlanRepository;
import com.fintech.ivpcommandservice.event.outbound.PlanCreatedEvent;
import com.fintech.ivpcommandservice.exception.InvalidCommandException;
import com.fintech.ivpcommandservice.kafka.producer.IvpEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class CreatePlanCommandHandler {

    private final InvestmentPlanRepository planRepository;
    private final IvpEventProducer ivpEventProducer;

    @Transactional
    public void handle(CreatePlanCommand command) {
        log.info("Processing CreatePlan: userId={}, name='{}', investments={}, executionDay={}",
                command.userId(), command.name(),
                command.investments() != null ? command.investments().size() : 0,
                command.executionDay());

        validate(command);

        UUID planId = resolvePlanId(command);

        // Idempotency check: if plan already exists, skip silently
        if (planRepository.existsById(planId)) {
            log.info("Plan {} already exists, skipping (idempotent)", planId);
            return;
        }

        // Create domain entity
        List<PlanInvestment> investments = command.investments().stream()
                .map(dto -> new PlanInvestment(dto.instrument(), dto.amount()))
                .toList();

        InvestmentPlan plan = InvestmentPlan.create(
                planId, command.userId(), command.name(), investments, command.executionDay()
        );

        // Persist
        planRepository.save(plan);

        log.info("Created investment plan: planId={}, name={}", plan.getPlanId(), plan.getName());

        // Emit event
        ivpEventProducer.publishPlanCreated(buildEvent(plan, command));
    }


    private void validate(CreatePlanCommand command) {
        if (command.userId() == null) {
            throw new InvalidCommandException("userId must not be null");
        }
        if (command.name() == null || command.name().isBlank()) {
            throw new InvalidCommandException("Plan name must not be blank");
        }
        if (command.investments() == null || command.investments().isEmpty()) {
            throw new InvalidCommandException("Investments must not be empty");
        }
        if (command.executionDay() < 1 || command.executionDay() > 28) {
            throw new InvalidCommandException("Execution day must be between 1 and 28");
        }
        for (PlanInvestmentDto inv : command.investments()) {
            if (inv.instrument() == null || inv.instrument().isBlank()) {
                throw new InvalidCommandException("Investment instrument must not be blank");
            }
            if (inv.amount() == null || inv.amount().signum() <= 0) {
                throw new InvalidCommandException("Investment amount must be greater than zero");
            }
        }
    }

    private UUID resolvePlanId(CreatePlanCommand command) {
        if (command.idempotencyKey() != null && !command.idempotencyKey().isBlank()) {
            return UUID.nameUUIDFromBytes(command.idempotencyKey().getBytes(StandardCharsets.UTF_8));
        }
        return UUID.randomUUID();
    }

    private PlanCreatedEvent buildEvent(InvestmentPlan plan, CreatePlanCommand command) {
        return new PlanCreatedEvent(
                UUID.randomUUID(),
                plan.getPlanId(),
                plan.getUserId(),
                plan.getName(),
                command.investments(),
                plan.getExecutionDay(),
                Instant.now()
        );
    }
}

