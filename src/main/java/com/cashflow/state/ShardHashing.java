package com.cashflow.state;

public final class ShardHashing {

    public static final int DEFAULT_SHARD_COUNT = 64;
    public static final int MIN_ENTRIES_PER_SHARD = 16;

    private ShardHashing() {
    }

    public static int computeShardCount(int maxEntries) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive, got: " + maxEntries);
        }
        return Math.max(1, Math.min(DEFAULT_SHARD_COUNT, maxEntries / MIN_ENTRIES_PER_SHARD));
    }

    public static int shardCapacity(int maxEntries, int shardCount, int shardIndex) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive, got: " + maxEntries);
        }
        if (shardCount <= 0 || shardCount > maxEntries) {
            throw new IllegalArgumentException("shardCount must be in [1, maxEntries], got: " + shardCount);
        }
        if (shardIndex < 0 || shardIndex >= shardCount) {
            throw new IllegalArgumentException("shardIndex out of bounds: " + shardIndex);
        }
        int baseCapacity = maxEntries / shardCount;
        int remainder = maxEntries % shardCount;
        return baseCapacity + (shardIndex < remainder ? 1 : 0);
    }

    public static int shardIndex(String key, int shardCount) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive, got: " + shardCount);
        }
        int h = key.hashCode();
        h ^= (h >>> 16);
        h *= 0x85ebca6b;
        h ^= (h >>> 13);
        h *= 0xc2b2ae35;
        h ^= (h >>> 16);
        return Math.floorMod(h, shardCount);
    }
}
