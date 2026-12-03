package com.cashflow.v2.api.dto;

import java.math.BigDecimal;

/**
 * Live progress and completion summary returned by the Audit REST API.
 */
public record AuditStatusResponse(
        String batchName,
        String status,
        long expectedCount,
        long processedCount,
        long skippedOutOfWindowCount,
        long duplicateCount,
        long alertCount,
        boolean producerCompleted,
        Long executionTimeMs,
        BigDecimal tps
) {
}
