package com.cashflow.state;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class BoundedAccountStateStore {

    private final int maxAccounts;
    private final long slidingWindowSeconds;
    private final int maxSlidingEntriesPerAccount;
    private final AccountShard[] shards;
    private final AtomicLong evictionCount = new AtomicLong(0L);

    public BoundedAccountStateStore(
            @Value("${cashflow.audit.max-accounts}") int maxAccounts,
            @Value("${cashflow.audit.sliding-window-seconds}") long slidingWindowSeconds,
            @Value("${cashflow.audit.max-sliding-entries-per-account}") int maxSlidingEntriesPerAccount
    ) {
        if (maxAccounts <= 0) {
            throw new IllegalArgumentException("maxAccounts must be positive, got: " + maxAccounts);
        }
        if (slidingWindowSeconds <= 0 || slidingWindowSeconds > SlidingWindowTracker.MAX_WINDOW_SECONDS) {
            throw new IllegalArgumentException(
                    "slidingWindowSeconds must be in [1, " + SlidingWindowTracker.MAX_WINDOW_SECONDS + "]");
        }
        if (maxSlidingEntriesPerAccount <= 0) {
            throw new IllegalArgumentException(
                    "maxSlidingEntriesPerAccount must be positive, got: " + maxSlidingEntriesPerAccount);
        }

        this.maxAccounts = maxAccounts;
        this.slidingWindowSeconds = slidingWindowSeconds;
        this.maxSlidingEntriesPerAccount = maxSlidingEntriesPerAccount;

        int shardCount = ShardHashing.computeShardCount(maxAccounts);
        this.shards = new AccountShard[shardCount];
        for (int i = 0; i < shardCount; i++) {
            int cap = ShardHashing.shardCapacity(maxAccounts, shardCount, i);
            this.shards[i] = new AccountShard(cap, maxAccounts, evictionCount);
        }
    }

    public AccountState getOrCreate(String accountId) {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId must not be null or blank");
        }
        AccountShard shard = shards[ShardHashing.shardIndex(accountId, shards.length)];
        return shard.getOrCreate(accountId, slidingWindowSeconds, maxSlidingEntriesPerAccount);
    }

    public void clear() {
        for (AccountShard shard : shards) {
            shard.clear();
        }
        evictionCount.set(0L);
    }

    public int size() {
        int total = 0;
        for (AccountShard shard : shards) {
            total += shard.size();
        }
        return total;
    }

    public int getMaxAccounts() {
        return maxAccounts;
    }

    public long getEvictionCount() {
        return evictionCount.get();
    }

    private static boolean shouldLogEviction(long count) {
        return count == 1L || count == 10L || count == 100L || (count % 1_000L == 0L);
    }

    private static final class AccountShard {
        private final LinkedHashMap<String, AccountState> map;

        private AccountShard(int maxCapacity, int totalMaxAccounts, AtomicLong evictionCount) {
            int initialCap = Math.min(Math.max(16, maxCapacity / 4), 16_384);
            // accessOrder=true (LRU) retains active accounts under memory cap pressure
            this.map = new LinkedHashMap<>(initialCap, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, AccountState> eldest) {
                    if (size() > maxCapacity) {
                        long totalEvictions = evictionCount.incrementAndGet();
                        if (shouldLogEviction(totalEvictions)) {
                            log.warn(
                                    "LRU eviction triggered in BoundedAccountStateStore (totalEvictions={}, maxAccounts={}, evictedAccountId={}). "
                                            + "Evicted accounts lose shift CUMULATIVE_LIMIT/MULE_ACCOUNT totals; consider raising cashflow.audit.max-accounts.",
                                    totalEvictions, totalMaxAccounts, eldest.getKey()
                            );
                        }
                        return true;
                    }
                    return false;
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
