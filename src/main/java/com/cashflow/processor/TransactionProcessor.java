package com.cashflow.processor;

import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.repository.AlertEventBatchRepository;
import com.cashflow.rule.RuleEngine;
import com.cashflow.state.AccountState;
import com.cashflow.state.BoundedAccountStateStore;
import com.cashflow.state.BoundedIdempotencyStore;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TransactionProcessor {

    private static final int MAX_DB_INSERT_RETRIES_LIMIT = 100;
    private static final long MAX_DB_RETRY_BACKOFF_MS = 60_000L;

    private final BatchStateManager batchStateManager;
    private final BoundedIdempotencyStore idempotencyStore;
    private final BoundedAccountStateStore accountStateStore;
    private final TransactionValidator transactionValidator;
    private final RuleEngine ruleEngine;
    private final AlertEventBatchRepository alertEventBatchRepository;
    private final int maxDbInsertRetries;
    private final long dbRetryBackoffMs;
    private final ReentrantReadWriteLock stateLock = new ReentrantReadWriteLock();

    @Autowired
    public TransactionProcessor(
            BatchStateManager batchStateManager,
            BoundedIdempotencyStore idempotencyStore,
            BoundedAccountStateStore accountStateStore,
            TransactionValidator transactionValidator,
            RuleEngine ruleEngine,
            AlertEventBatchRepository alertEventBatchRepository,
            @Value("${cashflow.audit.db-insert-max-retries}") int maxDbInsertRetries,
            @Value("${cashflow.audit.db-retry-backoff-ms}") long dbRetryBackoffMs
    ) {
        if (batchStateManager == null) {
            throw new IllegalArgumentException("batchStateManager must not be null");
        }
        if (idempotencyStore == null) {
            throw new IllegalArgumentException("idempotencyStore must not be null");
        }
        if (accountStateStore == null) {
            throw new IllegalArgumentException("accountStateStore must not be null");
        }
        if (transactionValidator == null) {
            throw new IllegalArgumentException("transactionValidator must not be null");
        }
        if (ruleEngine == null) {
            throw new IllegalArgumentException("ruleEngine must not be null");
        }
        if (alertEventBatchRepository == null) {
            throw new IllegalArgumentException("alertEventBatchRepository must not be null");
        }
        if (maxDbInsertRetries < 0 || maxDbInsertRetries > MAX_DB_INSERT_RETRIES_LIMIT) {
            throw new IllegalArgumentException(
                    "maxDbInsertRetries must be in [0, " + MAX_DB_INSERT_RETRIES_LIMIT + "], got: " + maxDbInsertRetries);
        }
        if (dbRetryBackoffMs < 0 || dbRetryBackoffMs > MAX_DB_RETRY_BACKOFF_MS) {
            throw new IllegalArgumentException(
                    "dbRetryBackoffMs must be in [0, " + MAX_DB_RETRY_BACKOFF_MS + "], got: " + dbRetryBackoffMs);
        }

        this.batchStateManager = batchStateManager;
        this.idempotencyStore = idempotencyStore;
        this.accountStateStore = accountStateStore;
        this.transactionValidator = transactionValidator;
        this.ruleEngine = ruleEngine;
        this.alertEventBatchRepository = alertEventBatchRepository;
        this.maxDbInsertRetries = maxDbInsertRetries;
        this.dbRetryBackoffMs = dbRetryBackoffMs;
    }

    public TransactionProcessor(
            BatchStateManager batchStateManager,
            BoundedIdempotencyStore idempotencyStore,
            RuleEngine ruleEngine,
            AlertEventBatchRepository alertEventBatchRepository,
            String windowStart,
            String windowEnd,
            long slidingWindowSeconds,
            int maxAccounts,
            int maxSlidingEntriesPerAccount,
            int maxDbInsertRetries,
            long dbRetryBackoffMs
    ) {
        this(
                batchStateManager,
                idempotencyStore,
                new BoundedAccountStateStore(maxAccounts, slidingWindowSeconds, maxSlidingEntriesPerAccount),
                new TransactionValidator(windowStart, windowEnd),
                ruleEngine,
                alertEventBatchRepository,
                maxDbInsertRetries,
                dbRetryBackoffMs
        );
    }

    public void processBatch(List<TransactionEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }

        BatchStateManager.ActiveBatchContext activeBatch;
        long processed = 0L;
        long skipped = 0L;
        long seen = 0L;
        List<AlertEvent> batchAlerts = null;

        stateLock.readLock().lock();
        try {
            activeBatch = batchStateManager.getActiveBatch();
            if (activeBatch == null) {
                log.warn("Ignoring micro-batch of {} event(s) because audit batch is not actively RUNNING", events.size());
                return;
            }

            for (int i = 0, size = events.size(); i < size; i++) {
                TransactionEvent rawEvent = events.get(i);
                TransactionEvent event = transactionValidator.normalizeAndValidate(rawEvent);
                if (event == null) {
                    log.warn("Skipping invalid transaction event in batch '{}': {}", activeBatch.batchName(), rawEvent);
                    skipped++;
                    seen++;
                    continue;
                }

                // Deduplicate before time-window check so redelivered out-of-window events are not double-counted
                if (!idempotencyStore.markIfNew(event.transactionId())) {
                    log.debug("Skipping duplicate transactionId={}", event.transactionId());
                    skipped++;
                    continue;
                }

                if (!transactionValidator.isWithinWindow(event.timestamp())) {
                    log.warn("Skipping out-of-window transaction {} at {} (allowed [{}, {}])",
                            event.transactionId(), event.timestamp().toLocalTime(),
                            transactionValidator.getWindowStart(), transactionValidator.getWindowEnd());
                    skipped++;
                    seen++;
                    continue;
                }

                AccountState accountState = accountStateStore.getOrCreate(event.accountId());
                List<AlertEvent> alerts;
                synchronized (accountState) {
                    accountState.recordTransaction(event.direction(), event.amount(), event.timestamp());
                    alerts = ruleEngine.evaluate(event, accountState, activeBatch.batchName());
                }

                if (!alerts.isEmpty()) {
                    if (batchAlerts == null) {
                        batchAlerts = new ArrayList<>();
                    }
                    batchAlerts.addAll(alerts);
                }
                processed++;
                seen++;
            }
        } finally {
            stateLock.readLock().unlock();
        }

        // Prevent orphan DB writes if batch became FAILED/COMPLETED while worker was in-flight
        if (!batchStateManager.isGenerationActive(activeBatch.generation())) {
            log.warn("Dropping stale micro-batch result for inactive generation={} (batch='{}')",
                    activeBatch.generation(), activeBatch.batchName());
            return;
        }

        // Strict finalization visibility order:
        // Flush ALERT_EVENT micro-batch to SQL Server (with bounded local DB retry) BEFORE updating counters.
        int persistedAlerts = 0;
        if (batchAlerts != null && !batchAlerts.isEmpty()) {
            persistedAlerts = persistAlertsWithBoundedRetry(activeBatch, batchAlerts);
            if (persistedAlerts < 0) {
                return; // Generation became inactive during retry
            }
        }

        batchStateManager.recordBatchOutcome(
                activeBatch.generation(),
                processed,
                skipped,
                persistedAlerts,
                seen
        );
    }

    public void resetState() {
        stateLock.writeLock().lock();
        try {
            idempotencyStore.clear();
            accountStateStore.clear();
            log.info("Reset TransactionProcessor in-memory state (idempotency store & account states cleared)");
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    public int trackedAccountCount() {
        stateLock.readLock().lock();
        try {
            return accountStateStore.size();
        } finally {
            stateLock.readLock().unlock();
        }
    }

    public long evictedAccountCount() {
        stateLock.readLock().lock();
        try {
            return accountStateStore.getEvictionCount();
        } finally {
            stateLock.readLock().unlock();
        }
    }

    private int persistAlertsWithBoundedRetry(
            BatchStateManager.ActiveBatchContext activeBatch,
            List<AlertEvent> batchAlerts
    ) {
        long maxAttempts = (long) maxDbInsertRetries + 1L;
        RuntimeException lastException = null;
        for (long attempt = 1L; attempt <= maxAttempts; attempt++) {
            if (!batchStateManager.isGenerationActive(activeBatch.generation())) {
                log.warn("Aborting alert DB flush for inactive generation={}", activeBatch.generation());
                return -1;
            }
            try {
                return alertEventBatchRepository.batchInsert(batchAlerts);
            } catch (IllegalArgumentException ex) {
                // Non-transient validation bug: fail fast without pointless retries
                batchStateManager.markFailed(
                        activeBatch.generation(),
                        "Non-transient ALERT_EVENT validation failure: " + ErrorMessages.format(ex)
                );
                throw ex;
            } catch (Error err) {
                batchStateManager.markFailed(
                        activeBatch.generation(),
                        "Fatal error during ALERT_EVENT batchInsert: " + ErrorMessages.format(err)
                );
                throw err;
            } catch (RuntimeException ex) {
                lastException = ex;
                if (attempt < maxAttempts) {
                    log.warn("Transient ALERT_EVENT batchInsert failure on attempt {}/{} for batch '{}': {}",
                            attempt, maxAttempts, activeBatch.batchName(), ex.getMessage());
                    sleepBackoff();
                }
            }
        }

        batchStateManager.markFailed(
                activeBatch.generation(),
                "Failed to persist ALERT_EVENT batch after " + maxAttempts + " attempts: "
                        + ErrorMessages.format(lastException)
        );
        throw lastException;
    }

    private void sleepBackoff() {
        if (dbRetryBackoffMs <= 0) {
            return;
        }
        try {
            Thread.sleep(dbRetryBackoffMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}
