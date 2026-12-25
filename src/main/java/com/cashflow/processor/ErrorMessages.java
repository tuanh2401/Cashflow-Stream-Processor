package com.cashflow.processor;

public final class ErrorMessages {

    private ErrorMessages() {
    }

    public static String format(Throwable ex) {
        if (ex == null) {
            return "Unknown error";
        }
        String message = ex.getMessage();
        return (message != null && !message.isBlank()) ? message : ex.getClass().getSimpleName();
    }
}
