package com.cashflow.state;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class BoundedIdempotencyStore {

    private final int maxSize;
    private final Shard[] shards;

    public BoundedIdempotencyStore(@Value("${cashflow.audit.idempotency-max-size}") int maxSize) {
        if (maxSize <= 0) {
            throw new IllegalArgumentException("maxSize must be positive, got: " + maxSize);
        }
        this.maxSize = maxSize;
        int shardCount = ShardHashing.computeShardCount(maxSize);
        this.shards = new Shard[shardCount];
        for (int i = 0; i < shardCount; i++) {
            this.shards[i] = new Shard(ShardHashing.shardCapacity(maxSize, shardCount, i));
        }
    }

    public boolean markIfNew(String transactionId) {
        if (transactionId == null || transactionId.isBlank()) {
            throw new IllegalArgumentException("transactionId must not be null or blank");
        }
        Shard shard = shards[ShardHashing.shardIndex(transactionId, shards.length)];
        return shard.markIfNew(transactionId);
    }

    public void clear() {
        for (Shard shard : shards) {
            shard.clear();
        }
    }

    public int size() {
        int total = 0;
        for (Shard shard : shards) {
            total += shard.size();
        }
        return total;
    }

    public int getMaxSize() {
        return maxSize;
    }

    private static final class Shard {
        private final LinkedHashMap<String, Boolean> map;

        private Shard(int maxCapacity) {
            int initialCapacity = Math.min(Math.max(16, maxCapacity / 4), 16_384);
            this.map = new LinkedHashMap<>(initialCapacity, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > maxCapacity;
                }
            };
        }

        private synchronized boolean markIfNew(String key) {
            if (map.containsKey(key)) {
                return false;
            }
            map.put(key, Boolean.TRUE);
            return true;
        }

        private synchronized void clear() {
            map.clear();
        }

        private synchronized int size() {
            return map.size();
        }
    }
}
