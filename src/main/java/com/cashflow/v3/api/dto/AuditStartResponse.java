package com.cashflow.v3.api.dto;

import com.cashflow.v3.processor.BatchStatus;
import java.time.LocalDateTime;

public record AuditStartResponse(
        String batchName,
        BatchStatus status,
        long expectedTransactions,
        LocalDateTime startedAt
) {
}
