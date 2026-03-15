package com.fintech.ivpcommandservice.domain.model;

import com.fintech.ivpcommandservice.exception.InvalidCommandException;
import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static lombok.AccessLevel.PROTECTED;

@Entity
@Table(name = "investment_plans")
@Getter
@NoArgsConstructor(access = PROTECTED)
public class InvestmentPlan {

    @Id
    private UUID planId;

    @Column(nullable = false)
    private UUID userId;

    @Column(nullable = false)
    private String name;

    @Column(nullable = false)
    private int executionDay;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PlanStatus status;

    @Column(nullable = false)
    private Instant createdAt;

    @Version
    private Long version;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "plan_investments", joinColumns = @JoinColumn(name = "plan_id"))
    private List<PlanInvestment> investments = new ArrayList<>();

    public static InvestmentPlan create(UUID planId, UUID userId, String name,
                                        List<PlanInvestment> investments, int executionDay) {
        if (userId == null) {
            throw new InvalidCommandException("userId must not be null");
        }
        if (name == null || name.isBlank()) {
            throw new InvalidCommandException("Plan name must not be blank");
        }
        if (investments == null || investments.isEmpty()) {
            throw new InvalidCommandException("Investments must not be empty");
        }
        if (executionDay < 1 || executionDay > 28) {
            throw new InvalidCommandException("Execution day must be between 1 and 28");
        }

        InvestmentPlan plan = new InvestmentPlan();
        plan.planId = planId;
        plan.userId = userId;
        plan.name = name;
        plan.executionDay = executionDay;
        plan.status = PlanStatus.ACTIVE;
        plan.createdAt = Instant.now();
        plan.investments = new ArrayList<>(investments);
        return plan;
    }
}

