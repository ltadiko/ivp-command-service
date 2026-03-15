package com.fintech.ivpcommandservice.domain.model;

import com.fintech.ivpcommandservice.exception.InvalidCommandException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PlanInvestmentTest {

    @Test
    void create_withValidInputs_succeeds() {
        PlanInvestment investment = new PlanInvestment("AAPL", new BigDecimal("100.00"));

        assertThat(investment.getInstrument()).isEqualTo("AAPL");
        assertThat(investment.getAmount()).isEqualByComparingTo(new BigDecimal("100.00"));
    }

    @Test
    void create_withBlankInstrument_throwsException() {
        assertThatThrownBy(() -> new PlanInvestment("", new BigDecimal("100.00")))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Instrument");
    }

    @Test
    void create_withNullInstrument_throwsException() {
        assertThatThrownBy(() -> new PlanInvestment(null, new BigDecimal("100.00")))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Instrument");
    }

    @Test
    void create_withZeroAmount_throwsException() {
        assertThatThrownBy(() -> new PlanInvestment("AAPL", BigDecimal.ZERO))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Amount");
    }

    @Test
    void create_withNegativeAmount_throwsException() {
        assertThatThrownBy(() -> new PlanInvestment("AAPL", new BigDecimal("-50.00")))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Amount");
    }
}

