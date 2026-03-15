package com.fintech.ivpcommandservice.domain.repository;

import com.fintech.ivpcommandservice.domain.model.PlanExecution;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;

public interface PlanExecutionRepository extends JpaRepository<PlanExecution, UUID> {

    boolean existsByPlanIdAndExecutionDate(UUID planId, LocalDate executionDate);

    @Query("SELECT e FROM PlanExecution e JOIN e.orders o WHERE o.orderId = :orderId")
    Optional<PlanExecution> findByOrderId(@Param("orderId") UUID orderId);
}

