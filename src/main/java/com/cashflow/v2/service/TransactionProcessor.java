package com.cashflow.v2.service;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.AuditLog;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.repository.AlertEventRepository;
import com.cashflow.v2.repository.AuditLogRepository;
import com.cashflow.v2.rule.RuleEngine;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Core streaming processor: filters time window, enforces idempotency, updates AccountState,
 * evaluates AML rules, batch-persists alerts, and records AUDIT_LOG upon batch completion.
 */
@Slf4j
@Service
public class TransactionProcessor {

    private final BatchStateManager batchStateManager;
    private final RuleEngine ruleEngine;
    private final AlertEventRepository alertEventRepository;
    private final AuditLogRepository auditLogRepository;
    private final LocalTime windowStart;
    private final LocalTime windowEnd;
    private final int batchInsertSize;

    public TransactionProcessor(
            BatchStateManager batchStateManager,
            RuleEngine ruleEngine,
            AlertEventRepository alertEventRepository,
            AuditLogRepository auditLogRepository,
            @Value("${audit.time-window.start:08:00:00}") String windowStartStr,
            @Value("${audit.time-window.end:09:00:00}") String windowEndStr,
            @Value("${audit.batch.insert-size:2000}") int batchInsertSize
    ) {
        this.batchStateManager = batchStateManager;
        this.ruleEngine = ruleEngine;
        this.alertEventRepository = alertEventRepository;
        this.auditLogRepository = auditLogRepository;
        this.windowStart = LocalTime.parse(windowStartStr);
        this.windowEnd = LocalTime.parse(windowEndStr);
        this.batchInsertSize = Math.max(1, batchInsertSize);
    }

    public void processBatch(List<TransactionEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }

        String currentBatch = batchStateManager.getBatchName();
        List<AlertEvent> alertBuffer = new ArrayList<>();
        long savedAlertsInBatch = 0;

        for (TransactionEvent event : events) {
            if (!isWithinTimeWindow(event)) {
                log.warn("Skipping out-of-window transaction: txId={}, accountId={}, timestamp={}",
                        event != null ? event.transactionId() : null,
                        event != null ? event.accountId() : null,
                        event != null ? event.timestamp() : null);
                batchStateManager.incrementSkippedOutOfWindow();
                continue;
            }

            if (!batchStateManager.markTransactionIfNew(event.transactionId())) {
                batchStateManager.incrementDuplicate();
                continue;
            }

            AccountState state = batchStateManager.getOrCreateAccountState(event.accountId());
            if (event.direction() == Direction.IN) {
                state.addIn(event.amount());
            } else if (event.direction() == Direction.OUT) {
                state.addOut(event.amount());
            }

            List<AlertEvent> alerts = ruleEngine.evaluateAll(currentBatch, event, state);
            if (!alerts.isEmpty()) {
                alertBuffer.addAll(alerts);
                if (alertBuffer.size() >= batchInsertSize) {
                    alertEventRepository.saveAll(alertBuffer);
                    savedAlertsInBatch += alertBuffer.size();
                    alertBuffer.clear();
                }
            }

            batchStateManager.incrementProcessed();
        }

        if (!alertBuffer.isEmpty()) {
            alertEventRepository.saveAll(alertBuffer);
            savedAlertsInBatch += alertBuffer.size();
            alertBuffer.clear();
        }

        batchStateManager.addAlerts(savedAlertsInBatch);
        checkAndFinalizeBatch();
    }

    public void checkAndFinalizeBatch() {
        if (!batchStateManager.tryFinalize()) {
            return;
        }

        long executionTimeMs = Math.max(1L, System.currentTimeMillis() - batchStateManager.getStartTimeMs());
        long totalProcessed = batchStateManager.getProcessedCount();
        long totalAlerts = batchStateManager.getAlertCount();
        BigDecimal tps = BigDecimal.valueOf(totalProcessed)
                .multiply(BigDecimal.valueOf(1000))
                .divide(BigDecimal.valueOf(executionTimeMs), 2, RoundingMode.HALF_UP);

        AuditLog auditLog = AuditLog.builder()
                .batchName(batchStateManager.getBatchName())
                .totalProcessed(totalProcessed)
                .totalAlerts(totalAlerts)
                .executionTimeMs(executionTimeMs)
                .tps(tps)
                .status("SUCCESS")
                .build();

        auditLogRepository.save(auditLog);
        batchStateManager.markSuccess(auditLog);
        log.info("Audit batch [{}] completed: processed={}, alerts={}, skippedOutOfWindow={}, duplicates={}, timeMs={}, tps={}",
                auditLog.getBatchName(), totalProcessed, totalAlerts,
                batchStateManager.getSkippedOutOfWindowCount(),
                batchStateManager.getDuplicateCount(),
                executionTimeMs, tps);
    }

    private boolean isWithinTimeWindow(TransactionEvent event) {
        if (event == null || event.timestamp() == null) {
            return false;
        }
        LocalTime txTime = event.timestamp().toLocalTime();
        return !txTime.isBefore(windowStart) && !txTime.isAfter(windowEnd);
    }
}
