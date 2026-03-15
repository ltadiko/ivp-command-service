package com.fintech.ivpcommandservice.domain.model;

import com.fintech.ivpcommandservice.exception.InvalidCommandException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InvestmentPlanTest {

    private static final UUID PLAN_ID = UUID.randomUUID();
    private static final UUID USER_ID = UUID.randomUUID();
    private static final List<PlanInvestment> VALID_INVESTMENTS = List.of(
            new PlanInvestment("AAPL", new BigDecimal("100.00"))
    );

    @Test
    void create_withValidInputs_succeeds() {
        InvestmentPlan plan = InvestmentPlan.create(PLAN_ID, USER_ID, "Monthly Tech", VALID_INVESTMENTS, 15);

        assertThat(plan.getPlanId()).isEqualTo(PLAN_ID);
        assertThat(plan.getUserId()).isEqualTo(USER_ID);
        assertThat(plan.getName()).isEqualTo("Monthly Tech");
        assertThat(plan.getExecutionDay()).isEqualTo(15);
        assertThat(plan.getStatus()).isEqualTo(PlanStatus.ACTIVE);
        assertThat(plan.getCreatedAt()).isNotNull();
        assertThat(plan.getInvestments()).hasSize(1);
    }

    @Test
    void create_withNullUserId_throwsException() {
        assertThatThrownBy(() -> InvestmentPlan.create(PLAN_ID, null, "Test", VALID_INVESTMENTS, 15))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("userId");
    }

    @Test
    void create_withBlankName_throwsException() {
        assertThatThrownBy(() -> InvestmentPlan.create(PLAN_ID, USER_ID, "", VALID_INVESTMENTS, 15))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("name");
    }

    @Test
    void create_withEmptyInvestments_throwsException() {
        assertThatThrownBy(() -> InvestmentPlan.create(PLAN_ID, USER_ID, "Test", Collections.emptyList(), 15))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Investments");
    }

    @Test
    void create_withNullInvestments_throwsException() {
        assertThatThrownBy(() -> InvestmentPlan.create(PLAN_ID, USER_ID, "Test", null, 15))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Investments");
    }

    @Test
    void create_withExecutionDay0_throwsException() {
        assertThatThrownBy(() -> InvestmentPlan.create(PLAN_ID, USER_ID, "Test", VALID_INVESTMENTS, 0))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Execution day");
    }

    @Test
    void create_withExecutionDay29_throwsException() {
        assertThatThrownBy(() -> InvestmentPlan.create(PLAN_ID, USER_ID, "Test", VALID_INVESTMENTS, 29))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Execution day");
    }

    @Test
    void create_withExecutionDay1_succeeds() {
        InvestmentPlan plan = InvestmentPlan.create(PLAN_ID, USER_ID, "Test", VALID_INVESTMENTS, 1);
        assertThat(plan.getExecutionDay()).isEqualTo(1);
    }

    @Test
    void create_withExecutionDay28_succeeds() {
        InvestmentPlan plan = InvestmentPlan.create(PLAN_ID, USER_ID, "Test", VALID_INVESTMENTS, 28);
        assertThat(plan.getExecutionDay()).isEqualTo(28);
    }
}

