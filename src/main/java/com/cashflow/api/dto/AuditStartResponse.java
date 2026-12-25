package com.cashflow.api.dto;

import com.cashflow.processor.BatchStatus;
import java.time.LocalDateTime;

public record AuditStartResponse(
        String batchName,
        BatchStatus status,
        long expectedTransactions,
        LocalDateTime startedAt
) {
}
