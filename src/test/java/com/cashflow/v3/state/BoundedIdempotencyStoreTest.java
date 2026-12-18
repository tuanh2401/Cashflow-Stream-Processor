package com.cashflow.v3.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class BoundedIdempotencyStoreTest {

    @Test
    void markIfNew_uniqueAndDuplicateIds_detectsDuplicatesAccurately() {
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(100);

        assertThat(store.markIfNew("TXN-1")).isTrue();
        assertThat(store.markIfNew("TXN-2")).isTrue();
        assertThat(store.markIfNew("TXN-1")).isFalse();
        assertThat(store.size()).isEqualTo(2);
    }

    @Test
    void markIfNew_exceedingSmallMaxSize_evictsOldestDeterministicallyAndBoundsMemory() {
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(3);

        assertThat(store.markIfNew("TXN-1")).isTrue();
        assertThat(store.markIfNew("TXN-2")).isTrue();
        assertThat(store.markIfNew("TXN-3")).isTrue();
        assertThat(store.size()).isEqualTo(3);

        // Adding 4th unique key must evict TXN-1 (oldest)
        assertThat(store.markIfNew("TXN-4")).isTrue();
        assertThat(store.size()).isEqualTo(3);
        assertThat(store.markIfNew("TXN-2")).isFalse();
        assertThat(store.markIfNew("TXN-3")).isFalse();
        assertThat(store.markIfNew("TXN-4")).isFalse();
        // TXN-1 was evicted, so it is treated as new again
        assertThat(store.markIfNew("TXN-1")).isTrue();
        assertThat(store.size()).isEqualTo(3);
    }

    @Test
    void markIfNew_shardedLargeCapacity_neverExceedsConfiguredMaxSize() {
        int maxSize = 200;
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(maxSize);

        for (int i = 0; i < 1000; i++) {
            store.markIfNew("TXN-" + i);
        }

        assertThat(store.size()).isLessThanOrEqualTo(maxSize);
    }

    @Test
    void clear_resetsAllEntriesForNextBatch() {
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(100);
        assertThat(store.markIfNew("TXN-1")).isTrue();
        assertThat(store.markIfNew("TXN-1")).isFalse();

        store.clear();

        assertThat(store.size()).isZero();
        assertThat(store.markIfNew("TXN-1")).isTrue();
    }

    @Test
    void markIfNew_nullOrBlankTransactionId_throwsIllegalArgumentException() {
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(100);

        assertThatThrownBy(() -> store.markIfNew(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.markIfNew(""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.markIfNew("   "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructor_nonPositiveMaxSize_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new BoundedIdempotencyStore(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BoundedIdempotencyStore(-5))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
