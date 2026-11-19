package com.example.cashflowproject.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record TransactionEvent(
        String transactionId,
        String accountId,
        BigDecimal amount,
        LocalDateTime timeStamp,
        String currency,
        String direction
) {
}
