package com.fintech.ivpcommandservice.handler;

import com.fintech.ivpcommandservice.command.inbound.ExecutePlanCommand;
import com.fintech.ivpcommandservice.command.outbound.CreateOrderCommand;
import com.fintech.ivpcommandservice.command.outbound.OrderDirection;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import com.fintech.ivpcommandservice.domain.model.PlanExecution;
import com.fintech.ivpcommandservice.domain.model.PlanInvestment;
import com.fintech.ivpcommandservice.domain.repository.InvestmentPlanRepository;
import com.fintech.ivpcommandservice.domain.repository.PlanExecutionRepository;
import com.fintech.ivpcommandservice.exception.PlanNotFoundException;
import com.fintech.ivpcommandservice.kafka.producer.OrderCommandProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ExecutePlanCommandHandlerTest {

    @Mock
    private InvestmentPlanRepository planRepository;

    @Mock
    private PlanExecutionRepository executionRepository;

    @Mock
    private OrderCommandProducer orderCommandProducer;

    @InjectMocks
    private ExecutePlanCommandHandler handler;

    private static final UUID PLAN_ID = UUID.randomUUID();
    private static final UUID USER_ID = UUID.randomUUID();
    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 3, 1);

    private InvestmentPlan createPlan() {
        return InvestmentPlan.create(
                PLAN_ID, USER_ID, "Monthly Tech",
                List.of(
                        new PlanInvestment("AAPL", new BigDecimal("100.00")),
                        new PlanInvestment("GOOGL", new BigDecimal("50.00"))
                ),
                15
        );
    }

    private ExecutePlanCommand validCommand() {
        return new ExecutePlanCommand(PLAN_ID, EXECUTION_DATE);
    }

    // --- Happy path ---

    @Test
    void handle_validPlan_createsExecutionAndPublishesOrders() {
        InvestmentPlan plan = createPlan();
        when(planRepository.findById(PLAN_ID)).thenReturn(Optional.of(plan));
        when(executionRepository.existsByPlanIdAndExecutionDate(PLAN_ID, EXECUTION_DATE)).thenReturn(false);

        handler.handle(validCommand());

        ArgumentCaptor<PlanExecution> execCaptor = ArgumentCaptor.forClass(PlanExecution.class);
        verify(executionRepository).save(execCaptor.capture());
        PlanExecution saved = execCaptor.getValue();
        assertThat(saved.getPlanId()).isEqualTo(PLAN_ID);
        assertThat(saved.getExecutionDate()).isEqualTo(EXECUTION_DATE);
        assertThat(saved.getOrders()).hasSize(2);

        verify(orderCommandProducer, times(2)).publishCreateOrder(any(CreateOrderCommand.class));
    }

    // --- Unknown plan ---

    @Test
    void handle_unknownPlan_throwsPlanNotFound() {
        when(planRepository.findById(PLAN_ID)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> handler.handle(validCommand()))
                .isInstanceOf(PlanNotFoundException.class)
                .hasMessageContaining(PLAN_ID.toString());
    }

    // --- Idempotent duplicate ---

    @Test
    void handle_duplicateExecution_skipsWithoutError() {
        InvestmentPlan plan = createPlan();
        when(planRepository.findById(PLAN_ID)).thenReturn(Optional.of(plan));
        when(executionRepository.existsByPlanIdAndExecutionDate(PLAN_ID, EXECUTION_DATE)).thenReturn(true);

        handler.handle(validCommand());

        verify(executionRepository, never()).save(any());
        verify(orderCommandProducer, never()).publishCreateOrder(any());
    }

    // --- Verify CreateOrderCommand correctness ---

    @Test
    void handle_createsCorrectCreateOrderCommand() {
        InvestmentPlan plan = createPlan();
        when(planRepository.findById(PLAN_ID)).thenReturn(Optional.of(plan));
        when(executionRepository.existsByPlanIdAndExecutionDate(PLAN_ID, EXECUTION_DATE)).thenReturn(false);

        handler.handle(validCommand());

        ArgumentCaptor<CreateOrderCommand> cmdCaptor = ArgumentCaptor.forClass(CreateOrderCommand.class);
        verify(orderCommandProducer, times(2)).publishCreateOrder(cmdCaptor.capture());
        List<CreateOrderCommand> commands = cmdCaptor.getAllValues();

        // Verify first order
        CreateOrderCommand cmd1 = commands.getFirst();
        assertThat(cmd1.orderId()).isNotNull();
        assertThat(cmd1.userId()).isEqualTo(USER_ID);
        assertThat(cmd1.instrument()).isEqualTo("AAPL");
        assertThat(cmd1.amount()).isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(cmd1.orderDirection()).isEqualTo(OrderDirection.BUY);
        assertThat(cmd1.planId()).isEqualTo(PLAN_ID);
        assertThat(cmd1.executionId()).isNotNull();

        // Verify second order
        CreateOrderCommand cmd2 = commands.get(1);
        assertThat(cmd2.instrument()).isEqualTo("GOOGL");
        assertThat(cmd2.amount()).isEqualByComparingTo(new BigDecimal("50.00"));
        assertThat(cmd2.orderDirection()).isEqualTo(OrderDirection.BUY);
        assertThat(cmd2.planId()).isEqualTo(PLAN_ID);
        assertThat(cmd2.executionId()).isEqualTo(cmd1.executionId()); // same execution
    }
}

