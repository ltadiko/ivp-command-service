package com.fintech.ivpcommandservice.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.UUID;

import static lombok.AccessLevel.PROTECTED;

@Entity
@Table(name = "plan_orders")
@Getter
@NoArgsConstructor(access = PROTECTED)
public class PlanOrder {

    @Id
    private UUID orderId;

    @Column(nullable = false)
    private String instrument;

    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    @Column
    private String failureReason;

    public static PlanOrder create(UUID orderId, String instrument, BigDecimal amount) {
        PlanOrder order = new PlanOrder();
        order.orderId = orderId;
        order.instrument = instrument;
        order.amount = amount;
        order.status = OrderStatus.PENDING;
        return order;
    }

    /**
     * Marks this order as filled (idempotent).
     *
     * @return true if state actually changed, false if already processed
     */
    public boolean markFilled() {
        if (this.status != OrderStatus.PENDING) {
            return false;
        }
        this.status = OrderStatus.FILLED;
        return true;
    }

    /**
     * Marks this order as rejected with a reason (idempotent).
     *
     * @return true if state actually changed, false if already processed
     */
    public boolean markRejected(String reason) {
        if (this.status != OrderStatus.PENDING) {
            return false;
        }
        this.status = OrderStatus.REJECTED;
        this.failureReason = reason;
        return true;
    }

    /**
     * @return true if the order has a final status (FILLED or REJECTED)
     */
    public boolean isResolved() {
        return this.status == OrderStatus.FILLED || this.status == OrderStatus.REJECTED;
    }
}

