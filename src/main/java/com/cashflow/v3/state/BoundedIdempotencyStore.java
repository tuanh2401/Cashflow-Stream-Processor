package com.cashflow.v3.state;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class BoundedIdempotencyStore {

    private static final int DEFAULT_SHARD_COUNT = 64;
    private static final int MIN_ENTRIES_PER_SHARD = 16;

    private final int maxSize;
    private final Shard[] shards;

    public BoundedIdempotencyStore(@Value("${cashflow.audit.idempotency-max-size:1200000}") int maxSize) {
        if (maxSize <= 0) {
            throw new IllegalArgumentException("maxSize must be positive, got: " + maxSize);
        }
        this.maxSize = maxSize;
        int shardCount = Math.max(1, Math.min(DEFAULT_SHARD_COUNT, maxSize / MIN_ENTRIES_PER_SHARD));
        this.shards = new Shard[shardCount];
        int baseCapacity = maxSize / shardCount;
        int remainder = maxSize % shardCount;
        for (int i = 0; i < shardCount; i++) {
            int cap = baseCapacity + (i < remainder ? 1 : 0);
            this.shards[i] = new Shard(cap);
        }
    }

    public boolean markIfNew(String transactionId) {
        if (transactionId == null || transactionId.isBlank()) {
            throw new IllegalArgumentException("transactionId must not be null or blank");
        }
        Shard shard = shardFor(transactionId);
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

    private Shard shardFor(String key) {
        int h = key.hashCode();
        h ^= (h >>> 16);
        h *= 0x85ebca6b;
        h ^= (h >>> 13);
        h *= 0xc2b2ae35;
        h ^= (h >>> 16);
        int index = Math.floorMod(h, shards.length);
        return shards[index];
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
