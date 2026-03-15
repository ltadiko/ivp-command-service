package com.fintech.ivpcommandservice.domain.repository;

import com.fintech.ivpcommandservice.TestcontainersConfiguration;
import com.fintech.ivpcommandservice.domain.model.PlanExecution;
import com.fintech.ivpcommandservice.domain.model.PlanOrder;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Transactional
class PlanExecutionRepositoryTest {

    @Autowired
    private PlanExecutionRepository executionRepository;

    private static final UUID PLAN_ID = UUID.randomUUID();
    private static final LocalDate EXECUTION_DATE = LocalDate.of(2026, 3, 1);

    private PlanExecution createAndSaveExecution(UUID planId, LocalDate date) {
        PlanExecution execution = PlanExecution.create(UUID.randomUUID(), planId, date);
        PlanOrder order1 = PlanOrder.create(UUID.randomUUID(), "AAPL", new BigDecimal("100.00"));
        PlanOrder order2 = PlanOrder.create(UUID.randomUUID(), "GOOGL", new BigDecimal("50.00"));
        execution.addOrder(order1);
        execution.addOrder(order2);
        return executionRepository.saveAndFlush(execution);
    }

    @Test
    void findByOrderId_existingOrder_returnsExecution() {
        PlanExecution saved = createAndSaveExecution(PLAN_ID, EXECUTION_DATE);
        UUID orderId = saved.getOrders().getFirst().getOrderId();

        Optional<PlanExecution> found = executionRepository.findByOrderId(orderId);

        assertThat(found).isPresent();
        assertThat(found.get().getExecutionId()).isEqualTo(saved.getExecutionId());
    }

    @Test
    void findByOrderId_unknownOrder_returnsEmpty() {
        createAndSaveExecution(PLAN_ID, EXECUTION_DATE);

        Optional<PlanExecution> found = executionRepository.findByOrderId(UUID.randomUUID());

        assertThat(found).isEmpty();
    }

    @Test
    void existsByPlanIdAndExecutionDate_exists_returnsTrue() {
        createAndSaveExecution(PLAN_ID, EXECUTION_DATE);

        assertThat(executionRepository.existsByPlanIdAndExecutionDate(PLAN_ID, EXECUTION_DATE)).isTrue();
    }

    @Test
    void existsByPlanIdAndExecutionDate_notExists_returnsFalse() {
        assertThat(executionRepository.existsByPlanIdAndExecutionDate(PLAN_ID, EXECUTION_DATE)).isFalse();
    }

    @Test
    void existsByPlanIdAndExecutionDate_samePlanDifferentDate_returnsFalse() {
        createAndSaveExecution(PLAN_ID, EXECUTION_DATE);

        assertThat(executionRepository.existsByPlanIdAndExecutionDate(PLAN_ID, LocalDate.of(2026, 4, 1)))
                .isFalse();
    }

    @Test
    void uniqueConstraint_samePlanAndDate_throwsException() {
        createAndSaveExecution(PLAN_ID, EXECUTION_DATE);

        PlanExecution duplicate = PlanExecution.create(UUID.randomUUID(), PLAN_ID, EXECUTION_DATE);
        duplicate.addOrder(PlanOrder.create(UUID.randomUUID(), "MSFT", new BigDecimal("200.00")));

        assertThatThrownBy(() -> executionRepository.saveAndFlush(duplicate))
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}

