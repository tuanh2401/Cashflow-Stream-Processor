package com.cashflow.v2.domain.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Immutable event representing a single financial transaction.
 */
public record TransactionEvent(
        String transactionId,
        String accountId,
        BigDecimal amount,
        LocalDateTime timestamp,
        String currency,
        Direction direction
) {
}
