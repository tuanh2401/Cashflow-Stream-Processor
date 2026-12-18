package com.cashflow.v3.processor;

import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.repository.AlertEventBatchRepository;
import com.cashflow.v3.rule.RuleEngine;
import com.cashflow.v3.state.AccountState;
import com.cashflow.v3.state.BoundedIdempotencyStore;
import com.cashflow.v3.state.SlidingWindowTracker;
import java.math.BigDecimal;
import java.time.LocalTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TransactionProcessor {

    private static final int DEFAULT_SHARD_COUNT = 64;
    private static final int MIN_ACCOUNTS_PER_SHARD = 16;
    private static final int MAX_ID_LENGTH = 100;
    private static final int MAX_AMOUNT_SCALE = 18;
    private static final BigDecimal MAX_DECIMAL_19_2 = new BigDecimal("99999999999999999.99");
    private static final int MIN_SQL_YEAR = 1;
    private static final int MAX_SQL_YEAR = 9999;
    private static final int DEFAULT_DB_INSERT_MAX_RETRIES = 2;
    private static final long DEFAULT_DB_RETRY_BACKOFF_MS = 25L;

    private final BatchStateManager batchStateManager;
    private final BoundedIdempotencyStore idempotencyStore;
    private final RuleEngine ruleEngine;
    private final AlertEventBatchRepository alertEventBatchRepository;
    private final LocalTime windowStart;
    private final LocalTime windowEnd;
    private final long slidingWindowSeconds;
    private final int maxSlidingEntriesPerAccount;
    private final int maxDbInsertRetries;
    private final long dbRetryBackoffMs;
    private final AccountShard[] accountShards;
    private final ReentrantReadWriteLock stateLock = new ReentrantReadWriteLock();

    @Autowired
    public TransactionProcessor(
            BatchStateManager batchStateManager,
            BoundedIdempotencyStore idempotencyStore,
            RuleEngine ruleEngine,
            AlertEventBatchRepository alertEventBatchRepository,
            @Value("${cashflow.audit.window-start:08:00:00}") String windowStart,
            @Value("${cashflow.audit.window-end:09:00:00}") String windowEnd,
            @Value("${cashflow.audit.sliding-window-seconds:60}") long slidingWindowSeconds,
            @Value("${cashflow.audit.max-accounts:500000}") int maxAccounts,
            @Value("${cashflow.audit.max-sliding-entries-per-account:10000}") int maxSlidingEntriesPerAccount
    ) {
        this(batchStateManager, idempotencyStore, ruleEngine, alertEventBatchRepository,
                windowStart, windowEnd, slidingWindowSeconds, maxAccounts, maxSlidingEntriesPerAccount,
                DEFAULT_DB_INSERT_MAX_RETRIES, DEFAULT_DB_RETRY_BACKOFF_MS);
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
        if (batchStateManager == null) {
            throw new IllegalArgumentException("batchStateManager must not be null");
        }
        if (idempotencyStore == null) {
            throw new IllegalArgumentException("idempotencyStore must not be null");
        }
        if (ruleEngine == null) {
            throw new IllegalArgumentException("ruleEngine must not be null");
        }
        if (alertEventBatchRepository == null) {
            throw new IllegalArgumentException("alertEventBatchRepository must not be null");
        }
        if (windowStart == null || windowStart.isBlank() || windowEnd == null || windowEnd.isBlank()) {
            throw new IllegalArgumentException("windowStart and windowEnd must not be null or blank");
        }
        if (slidingWindowSeconds <= 0 || slidingWindowSeconds > SlidingWindowTracker.MAX_WINDOW_SECONDS) {
            throw new IllegalArgumentException(
                    "slidingWindowSeconds must be in [1, " + SlidingWindowTracker.MAX_WINDOW_SECONDS + "]");
        }
        if (maxAccounts <= 0) {
            throw new IllegalArgumentException("maxAccounts must be positive");
        }
        if (maxSlidingEntriesPerAccount <= 0) {
            throw new IllegalArgumentException("maxSlidingEntriesPerAccount must be positive");
        }
        if (maxDbInsertRetries < 0 || dbRetryBackoffMs < 0) {
            throw new IllegalArgumentException("maxDbInsertRetries and dbRetryBackoffMs must be non-negative");
        }

        LocalTime parsedStart;
        LocalTime parsedEnd;
        try {
            parsedStart = LocalTime.parse(windowStart);
            parsedEnd = LocalTime.parse(windowEnd);
        } catch (DateTimeParseException ex) {
            throw new IllegalArgumentException("Invalid time window format", ex);
        }
        if (parsedStart.isAfter(parsedEnd)) {
            throw new IllegalArgumentException("windowStart must not be after windowEnd");
        }

        this.batchStateManager = batchStateManager;
        this.idempotencyStore = idempotencyStore;
        this.ruleEngine = ruleEngine;
        this.alertEventBatchRepository = alertEventBatchRepository;
        this.windowStart = parsedStart;
        this.windowEnd = parsedEnd;
        this.slidingWindowSeconds = slidingWindowSeconds;
        this.maxSlidingEntriesPerAccount = maxSlidingEntriesPerAccount;
        this.maxDbInsertRetries = maxDbInsertRetries;
        this.dbRetryBackoffMs = dbRetryBackoffMs;

        int shardCount = Math.max(1, Math.min(DEFAULT_SHARD_COUNT, maxAccounts / MIN_ACCOUNTS_PER_SHARD));
        this.accountShards = new AccountShard[shardCount];
        int baseCap = maxAccounts / shardCount;
        int remainder = maxAccounts % shardCount;
        for (int i = 0; i < shardCount; i++) {
            this.accountShards[i] = new AccountShard(baseCap + (i < remainder ? 1 : 0));
        }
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
                TransactionEvent event = normalizeAndValidate(rawEvent);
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

                LocalTime txTime = event.timestamp().toLocalTime();
                if (txTime.isBefore(windowStart) || txTime.isAfter(windowEnd)) {
                    log.warn("Skipping out-of-window transaction {} at {} (allowed [{}, {}])",
                            event.transactionId(), txTime, windowStart, windowEnd);
                    skipped++;
                    seen++;
                    continue;
                }

                AccountState accountState = getOrCreateAccountState(event.accountId());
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
            for (AccountShard shard : accountShards) {
                shard.clear();
            }
            log.info("Reset TransactionProcessor in-memory state (idempotency store & account states cleared)");
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    public int trackedAccountCount() {
        stateLock.readLock().lock();
        try {
            int total = 0;
            for (AccountShard shard : accountShards) {
                total += shard.size();
            }
            return total;
        } finally {
            stateLock.readLock().unlock();
        }
    }

    private int persistAlertsWithBoundedRetry(
            BatchStateManager.ActiveBatchContext activeBatch,
            List<AlertEvent> batchAlerts
    ) {
        int maxAttempts = maxDbInsertRetries + 1;
        RuntimeException lastException = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            if (!batchStateManager.isGenerationActive(activeBatch.generation())) {
                log.warn("Aborting alert DB flush for inactive generation={}", activeBatch.generation());
                return -1;
            }
            try {
                return alertEventBatchRepository.batchInsert(batchAlerts);
            } catch (IllegalArgumentException ex) {
                // Non-transient validation bug: fail fast without pointless retries
                String reason = "Non-transient ALERT_EVENT validation failure: "
                        + (ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName());
                batchStateManager.markFailed(activeBatch.generation(), reason);
                throw ex;
            } catch (Error err) {
                String reason = "Fatal error during ALERT_EVENT batchInsert: "
                        + (err.getMessage() != null ? err.getMessage() : err.getClass().getSimpleName());
                batchStateManager.markFailed(activeBatch.generation(), reason);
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

        String reason = "Failed to persist ALERT_EVENT batch after " + maxAttempts + " attempts: "
                + (lastException.getMessage() != null ? lastException.getMessage() : lastException.getClass().getSimpleName());
        batchStateManager.markFailed(activeBatch.generation(), reason);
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

    private TransactionEvent normalizeAndValidate(TransactionEvent event) {
        if (event == null
                || event.transactionId() == null
                || event.accountId() == null
                || event.amount() == null
                || event.timestamp() == null
                || event.direction() == null
                || event.currency() == null) {
            return null;
        }
        // Use strip() (Unicode-aware) so isEmpty() matches String.isBlank() across all downstream stores
        String txId = event.transactionId().strip();
        String accId = event.accountId().strip();
        String currency = event.currency().strip();
        if (txId.isEmpty() || txId.length() > MAX_ID_LENGTH
                || accId.isEmpty() || accId.length() > MAX_ID_LENGTH
                || currency.isEmpty()) {
            return null;
        }

        // O(1) exponent/scale guard prevents BigDecimal DoS bombs (e.g., 1E+1000000000 or 1E-10000000)
        BigDecimal amount = event.amount();
        long integerDigits = (long) amount.precision() - amount.scale();
        if (Math.abs((long) amount.scale()) > MAX_AMOUNT_SCALE
                || integerDigits > 17L
                || amount.compareTo(BigDecimal.ZERO) <= 0
                || amount.compareTo(MAX_DECIMAL_19_2) > 0) {
            return null;
        }

        int year = event.timestamp().getYear();
        if (year < MIN_SQL_YEAR || year > MAX_SQL_YEAR) {
            return null;
        }

        // Zero allocation on the hot path when strings are already trimmed
        if (txId.equals(event.transactionId())
                && accId.equals(event.accountId())
                && currency.equals(event.currency())) {
            return event;
        }
        return new TransactionEvent(txId, accId, amount, event.timestamp(), currency, event.direction());
    }

    private AccountState getOrCreateAccountState(String accountId) {
        AccountShard shard = shardFor(accountId);
        return shard.getOrCreate(accountId, slidingWindowSeconds, maxSlidingEntriesPerAccount);
    }

    private AccountShard shardFor(String accountId) {
        int h = accountId.hashCode();
        h ^= (h >>> 16);
        h *= 0x85ebca6b;
        h ^= (h >>> 13);
        h *= 0xc2b2ae35;
        h ^= (h >>> 16);
        int index = Math.floorMod(h, accountShards.length);
        return accountShards[index];
    }

    private static final class AccountShard {
        private final LinkedHashMap<String, AccountState> map;

        private AccountShard(int maxCapacity) {
            int initialCap = Math.min(Math.max(16, maxCapacity / 4), 16_384);
            // accessOrder=true (LRU) retains active accounts under memory cap pressure
            this.map = new LinkedHashMap<>(initialCap, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, AccountState> eldest) {
                    return size() > maxCapacity;
                }
            };
        }

        private synchronized AccountState getOrCreate(
                String accountId,
                long slidingWindowSeconds,
                int maxSlidingEntries
        ) {
            AccountState existing = map.get(accountId);
            if (existing != null) {
                return existing;
            }
            AccountState created = new AccountState(accountId, slidingWindowSeconds, maxSlidingEntries);
            map.put(accountId, created);
            return created;
        }

        private synchronized void clear() {
            map.clear();
        }

        private synchronized int size() {
            return map.size();
        }
    }
}
