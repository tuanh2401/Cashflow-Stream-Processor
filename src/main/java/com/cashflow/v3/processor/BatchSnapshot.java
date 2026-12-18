package com.cashflow.v3.processor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record BatchSnapshot(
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
}
