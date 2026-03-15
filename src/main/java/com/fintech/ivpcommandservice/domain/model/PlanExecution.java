package com.fintech.ivpcommandservice.domain.model;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static lombok.AccessLevel.PROTECTED;

@Entity
@Table(name = "plan_executions", uniqueConstraints = {
        @UniqueConstraint(columnNames = {"plan_id", "execution_date"})
})
@Getter
@NoArgsConstructor(access = PROTECTED)
public class PlanExecution {

    @Id
    private UUID executionId;

    @Column(name = "plan_id", nullable = false)
    private UUID planId;

    @Column(name = "execution_date", nullable = false)
    private LocalDate executionDate;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ExecutionStatus status;

    @Enumerated(EnumType.STRING)
    @Column
    private ExecutionResult result;

    // EAGER: every operation on PlanExecution needs its orders (allOrdersResolved, findOrderById,
    // computeResult). Order count is bounded by plan investments (typically 2-10).
    @OneToMany(cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.EAGER)
    @JoinColumn(name = "execution_id")
    private List<PlanOrder> orders = new ArrayList<>();

    public static PlanExecution create(UUID executionId, UUID planId, LocalDate executionDate) {
        PlanExecution execution = new PlanExecution();
        execution.executionId = executionId;
        execution.planId = planId;
        execution.executionDate = executionDate;
        execution.status = ExecutionStatus.PENDING;
        execution.orders = new ArrayList<>();
        return execution;
    }

    public void addOrder(PlanOrder order) {
        this.orders.add(order);
    }

    public boolean allOrdersResolved() {
        return orders.stream().allMatch(PlanOrder::isResolved);
    }

    public ExecutionResult computeResult() {
        long filled = orders.stream()
                .filter(o -> o.getStatus() == OrderStatus.FILLED)
                .count();
        if (filled == orders.size()) {
            return ExecutionResult.FULLY_FILLED;
        }
        if (filled == 0) {
            return ExecutionResult.FULLY_REJECTED;
        }
        return ExecutionResult.PARTIALLY_FILLED;
    }

    /**
     * Completes this execution by computing and setting the result (idempotent).
     *
     * @return true if state actually changed, false if already completed
     */
    public boolean complete() {
        if (this.status != ExecutionStatus.PENDING) {
            return false;
        }
        this.status = ExecutionStatus.COMPLETED;
        this.result = computeResult();
        return true;
    }

    public Optional<PlanOrder> findOrderById(UUID orderId) {
        return orders.stream()
                .filter(o -> o.getOrderId().equals(orderId))
                .findFirst();
    }
}

