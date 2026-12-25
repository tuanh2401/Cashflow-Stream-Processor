package com.cashflow.domain;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record TransactionEvent(
        String transactionId,
        String accountId,
        BigDecimal amount,
        LocalDateTime timestamp,
        String currency,
        Direction direction
) {
}
