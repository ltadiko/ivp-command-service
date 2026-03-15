package com.fintech.ivpcommandservice.exception;

import java.time.LocalDate;
import java.util.UUID;

public class DuplicateExecutionException extends RuntimeException {

    public DuplicateExecutionException(UUID planId, LocalDate executionDate) {
        super("Execution already exists for plan=" + planId + " date=" + executionDate);
    }
}

