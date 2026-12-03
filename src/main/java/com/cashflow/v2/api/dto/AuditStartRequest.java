package com.cashflow.v2.api.dto;

/**
 * Optional request payload to start a new HVT post-audit batch.
 */
public record AuditStartRequest(
        String batchName,
        Long totalTransactions
) {
}
