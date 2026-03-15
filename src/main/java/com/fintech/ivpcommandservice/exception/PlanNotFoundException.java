package com.fintech.ivpcommandservice.exception;

import java.util.UUID;

public class PlanNotFoundException extends RuntimeException {

    public PlanNotFoundException(UUID planId) {
        super("Investment plan not found: " + planId);
    }
}

