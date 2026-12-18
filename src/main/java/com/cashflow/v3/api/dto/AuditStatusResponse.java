package com.cashflow.v3.api.dto;

import com.cashflow.v3.processor.BatchSnapshot;
import com.cashflow.v3.processor.BatchStatus;
import java.math.BigDecimal;
import java.time.LocalDateTime;

public record AuditStatusResponse(
        BatchStatus status,
        String batchName,
        long expectedTransactions,
        long totalSeenCount,
        long processedCount,
        long skippedCount,
        long alertCount,
        long elapsedMs,
        BigDecimal tps,
        LocalDateTime startedAt,
        LocalDateTime completedAt,
        String failureReason
) {

    public static AuditStatusResponse from(BatchSnapshot snapshot) {
        return new AuditStatusResponse(
                snapshot.status(),
                snapshot.batchName(),
                snapshot.expectedTransactions(),
                snapshot.totalSeenCount(),
                snapshot.processedCount(),
                snapshot.skippedCount(),
                snapshot.alertCount(),
                snapshot.elapsedMs(),
                snapshot.tps(),
                snapshot.startedAt(),
                snapshot.completedAt(),
                snapshot.failureReason()
        );
    }
}
