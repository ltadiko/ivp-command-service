package com.fintech.ivpcommandservice.domain.model;

import com.fintech.ivpcommandservice.exception.InvalidCommandException;
import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

import static lombok.AccessLevel.PROTECTED;

@Embeddable
@Getter
@NoArgsConstructor(access = PROTECTED)
@EqualsAndHashCode
public class PlanInvestment {

    @Column(nullable = false, length = 50)
    private String instrument;

    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    public PlanInvestment(String instrument, BigDecimal amount) {
        if (instrument == null || instrument.isBlank()) {
            throw new InvalidCommandException("Instrument must not be null or blank");
        }
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new InvalidCommandException("Amount must be greater than zero");
        }
        this.instrument = instrument;
        this.amount = amount;
    }
}

