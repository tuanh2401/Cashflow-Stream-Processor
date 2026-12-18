package com.cashflow.v3.processor;

public class BatchAlreadyRunningException extends RuntimeException {

    public BatchAlreadyRunningException(String message) {
        super(message);
    }
}
