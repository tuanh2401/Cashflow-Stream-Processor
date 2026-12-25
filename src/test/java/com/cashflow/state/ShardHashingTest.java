package com.cashflow.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ShardHashingTest {

    @Test
    void computeShardCount_scalesFromOneUpTo64Shards() {
        assertThat(ShardHashing.computeShardCount(1)).isEqualTo(1);
        assertThat(ShardHashing.computeShardCount(15)).isEqualTo(1);
        assertThat(ShardHashing.computeShardCount(32)).isEqualTo(2);
        assertThat(ShardHashing.computeShardCount(1024)).isEqualTo(64);
        assertThat(ShardHashing.computeShardCount(500_000)).isEqualTo(64);
    }

    @Test
    void shardCapacity_sumAcrossAllShardsEqualsExactMaxEntries() {
        int maxEntries = 500_003;
        int shardCount = ShardHashing.computeShardCount(maxEntries);
        int sum = 0;
        for (int i = 0; i < shardCount; i++) {
            int cap = ShardHashing.shardCapacity(maxEntries, shardCount, i);
            assertThat(cap).isPositive();
            sum += cap;
        }
        assertThat(sum).isEqualTo(maxEntries);
    }

    @Test
    void shardIndex_deterministicAndDistributesAcrossMultipleShards() {
        int shardCount = 64;
        int idx1 = ShardHashing.shardIndex("ACC-1001", shardCount);
        int idx2 = ShardHashing.shardIndex("ACC-1001", shardCount);
        assertThat(idx1).isEqualTo(idx2).isBetween(0, shardCount - 1);

        Set<Integer> observed = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            int idx = ShardHashing.shardIndex("ACC-" + i, shardCount);
            assertThat(idx).isBetween(0, shardCount - 1);
            observed.add(idx);
        }
        assertThat(observed.size()).isGreaterThan(50);
    }

    @Test
    void shardIndex_integerMinValueHashCodeAndCollisions_staysStrictlyWithinBounds() {
        // Known Java String whose hashCode() == Integer.MIN_VALUE
        String minHashKey = "polygenelubricants";
        assertThat(minHashKey.hashCode()).isEqualTo(Integer.MIN_VALUE);

        for (int shardCount : new int[]{1, 2, 16, 63, 64}) {
            assertThat(ShardHashing.shardIndex(minHashKey, shardCount)).isBetween(0, shardCount - 1);
            assertThat(ShardHashing.shardIndex("Aa", shardCount)).isBetween(0, shardCount - 1);
            assertThat(ShardHashing.shardIndex("BB", shardCount)).isBetween(0, shardCount - 1);
            assertThat(ShardHashing.shardIndex("", shardCount)).isBetween(0, shardCount - 1);
        }
    }

    @Test
    void invalidInputs_throwIllegalArgumentException() {
        assertThatThrownBy(() -> ShardHashing.computeShardCount(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardHashing.shardIndex(null, 64))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardHashing.shardIndex("ACC-1", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardHashing.shardCapacity(10, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardHashing.shardCapacity(10, 2, 2))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
