package com.example.cashflowproject.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record ViolationAlert(
        String transactionId,
        String accountId,
        String ruleType,
        BigDecimal amount,
        BigDecimal limitThreshold,
        String message,
        LocalDateTime timeStamp
) {
}
