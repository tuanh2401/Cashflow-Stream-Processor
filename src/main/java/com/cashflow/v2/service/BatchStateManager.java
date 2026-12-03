package com.cashflow.v2.service;

import com.cashflow.v2.domain.model.AuditLog;
import com.cashflow.v2.domain.state.AccountState;
import lombok.Getter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Holds in-memory batch state, bounded sharded idempotency store, and atomic counters.
 * Supports clean multi-batch resets without memory leaks.
 */
@Component
public class BatchStateManager {

    private static final int SHARD_COUNT = 64;

    private final IdempotencyShard[] idempotencyShards;
    private final ConcurrentHashMap<String, AccountState> accountStates = new ConcurrentHashMap<>();

    private final AtomicLong processedCount = new AtomicLong();
    private final AtomicLong skippedOutOfWindowCount = new AtomicLong();
    private final AtomicLong duplicateCount = new AtomicLong();
    private final AtomicLong alertCount = new AtomicLong();
    private final AtomicBoolean finalized = new AtomicBoolean(false);

    @Getter
    private volatile String batchName = "DEFAULT";
    @Getter
    private volatile long startTimeMs;
    @Getter
    private volatile long expectedCount;
    @Getter
    private volatile boolean producerCompleted;
    @Getter
    private volatile String status = "IDLE";
    @Getter
    private volatile AuditLog latestAuditLog;

    public BatchStateManager(@Value("${audit.idempotency.max-size:2000000}") int maxSeenIds) {
        int safeMax = Math.max(SHARD_COUNT, maxSeenIds);
        int perShardLimit = Math.max(1, (safeMax + SHARD_COUNT - 1) / SHARD_COUNT);
        this.idempotencyShards = new IdempotencyShard[SHARD_COUNT];
        for (int i = 0; i < SHARD_COUNT; i++) {
            this.idempotencyShards[i] = new IdempotencyShard(perShardLimit);
        }
    }

    /**
     * Resets all in-memory states, idempotency cache, and counters for a new audit batch.
     */
    public synchronized void resetForNewBatch(String newBatchName, long newExpectedCount) {
        accountStates.clear();
        for (IdempotencyShard shard : idempotencyShards) {
            shard.clear();
        }
        processedCount.set(0);
        skippedOutOfWindowCount.set(0);
        duplicateCount.set(0);
        alertCount.set(0);
        finalized.set(false);

        this.batchName = newBatchName;
        this.expectedCount = newExpectedCount;
        this.startTimeMs = System.currentTimeMillis();
        this.producerCompleted = false;
        this.status = "RUNNING";
        this.latestAuditLog = null;
    }

    /**
     * Marks a transactionId as seen if not already present, evicting the oldest ID in its shard
     * if the shard reaches its configured memory limit.
     *
     * @return true if this transactionId is new; false if it is a duplicate.
     */
    public boolean markTransactionIfNew(String transactionId) {
        if (transactionId == null) {
            return false;
        }
        int shardIdx = Math.floorMod(transactionId.hashCode(), SHARD_COUNT);
        return idempotencyShards[shardIdx].addIfAbsent(transactionId);
    }

    public AccountState getOrCreateAccountState(String accountId) {
        return accountStates.computeIfAbsent(accountId, k -> new AccountState());
    }

    public void incrementProcessed() {
        processedCount.incrementAndGet();
    }

    public void incrementSkippedOutOfWindow() {
        skippedOutOfWindowCount.incrementAndGet();
    }

    public void incrementDuplicate() {
        duplicateCount.incrementAndGet();
    }

    public void addAlerts(long count) {
        if (count > 0) {
            alertCount.addAndGet(count);
        }
    }

    public long getProcessedCount() {
        return processedCount.get();
    }

    public long getSkippedOutOfWindowCount() {
        return skippedOutOfWindowCount.get();
    }

    public long getDuplicateCount() {
        return duplicateCount.get();
    }

    public long getAlertCount() {
        return alertCount.get();
    }

    public long getTotalSeenEvents() {
        return processedCount.get() + skippedOutOfWindowCount.get() + duplicateCount.get();
    }

    public int getActiveAccountCount() {
        return accountStates.size();
    }

    public int getIdempotencyStoreSize() {
        int total = 0;
        for (IdempotencyShard shard : idempotencyShards) {
            total += shard.size();
        }
        return total;
    }

    public void markProducerCompleted(long actualProducedCount) {
        this.expectedCount = actualProducedCount;
        this.producerCompleted = true;
    }

    public boolean tryFinalize() {
        return producerCompleted
                && expectedCount > 0
                && getTotalSeenEvents() >= expectedCount
                && finalized.compareAndSet(false, true);
    }

    public void markSuccess(AuditLog auditLog) {
        this.latestAuditLog = auditLog;
        this.status = "SUCCESS";
    }

    public void markFailed() {
        this.status = "FAILED";
    }

    private static final class IdempotencyShard {
        private final int maxSize;
        private final Set<String> seen = new HashSet<>();
        private final Deque<String> fifoOrder = new ArrayDeque<>();

        private IdempotencyShard(int maxSize) {
            this.maxSize = maxSize;
        }

        synchronized boolean addIfAbsent(String txId) {
            if (!seen.add(txId)) {
                return false;
            }
            fifoOrder.addLast(txId);
            if (fifoOrder.size() > maxSize) {
                String oldest = fifoOrder.removeFirst();
                seen.remove(oldest);
            }
            return true;
        }

        synchronized void clear() {
            seen.clear();
            fifoOrder.clear();
        }

        synchronized int size() {
            return seen.size();
        }
    }
}
