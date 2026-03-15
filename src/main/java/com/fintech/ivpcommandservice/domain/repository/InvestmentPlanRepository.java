package com.fintech.ivpcommandservice.domain.repository;

import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface InvestmentPlanRepository extends JpaRepository<InvestmentPlan, UUID> {
}

