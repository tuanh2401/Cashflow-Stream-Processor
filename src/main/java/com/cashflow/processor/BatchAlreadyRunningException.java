package com.cashflow.processor;

public class BatchAlreadyRunningException extends RuntimeException {

    public BatchAlreadyRunningException(String message) {
        super(message);
    }
}
