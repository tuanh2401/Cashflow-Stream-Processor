package com.cashflow.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class BoundedAccountStateStoreTest {

    @Test
    void getOrCreate_returnsSameInstanceForSameAccountAndHonorsWindowConfig() {
        BoundedAccountStateStore store = new BoundedAccountStateStore(100, 90L, 500);
        AccountState first = store.getOrCreate("ACC-1");
        AccountState second = store.getOrCreate("ACC-1");

        assertThat(first).isSameAs(second);
        assertThat(first.getSlidingWindowSeconds()).isEqualTo(90L);
        assertThat(store.size()).isEqualTo(1);
        assertThat(store.getEvictionCount()).isZero();
    }

    @Test
    void exceedingMaxAccounts_evictsLruEntryIncrementsCounterAndLogsRateLimitedWarning() {
        Logger logger = (Logger) LoggerFactory.getLogger(BoundedAccountStateStore.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            // Small cap (5 -> 1 shard of capacity 5) for deterministic LRU behavior
            BoundedAccountStateStore store = new BoundedAccountStateStore(5, 60L, 100);
            AccountState hot = store.getOrCreate("ACC-HOT");
            store.getOrCreate("ACC-COLD-1");
            store.getOrCreate("ACC-2");
            store.getOrCreate("ACC-3");
            store.getOrCreate("ACC-4");

            // Touch ACC-HOT so ACC-COLD-1 becomes least recently used
            assertThat(store.getOrCreate("ACC-HOT")).isSameAs(hot);

            // Insert 20 more accounts -> 20 evictions, ACC-COLD-1 evicted first, ACC-HOT retained initially
            for (int i = 5; i < 25; i++) {
                store.getOrCreate("ACC-" + i);
            }

            assertThat(store.size()).isEqualTo(5);
            assertThat(store.getEvictionCount()).isEqualTo(20L);

            List<ILoggingEvent> warnings = appender.list.stream()
                    .filter(e -> e.getLevel() == Level.WARN)
                    .toList();
            // Rate-limited: must warn immediately on eviction #1 and #10, NOT 20 spam lines
            assertThat(warnings).hasSize(2);
            assertThat(warnings.getFirst().getFormattedMessage())
                    .contains("LRU eviction")
                    .contains("ACC-COLD-1");

            // clear() resets both tracked states and eviction counter
            store.clear();
            assertThat(store.size()).isZero();
            assertThat(store.getEvictionCount()).isZero();
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    void concurrentGetOrCreate_boundsSizeStrictlyUnderMultiThreadedPressure() throws Exception {
        BoundedAccountStateStore store = new BoundedAccountStateStore(128, 60L, 100);
        int threads = 8;
        int perThread = 200;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        go.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < perThread; i++) {
                        AccountState state = store.getOrCreate("ACC-" + tid + "-" + i);
                        assertThat(state).isNotNull();
                    }
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(store.size()).isLessThanOrEqualTo(128);
        assertThat(store.getEvictionCount()).isEqualTo((long) threads * perThread - store.size());
    }

    @Test
    void concurrentGetOrCreateAndClear_underHeavyEviction_neverThrowsAndMaintainsBounds() throws Exception {
        BoundedAccountStateStore store = new BoundedAccountStateStore(64, 60L, 100);
        int writers = 4;
        ExecutorService pool = Executors.newFixedThreadPool(writers + 1);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < writers; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    try {
                        start.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < 600; i++) {
                        assertThat(store.getOrCreate("ACC-C-" + tid + "-" + i)).isNotNull();
                    }
                }));
            }
            futures.add(pool.submit(() -> {
                try {
                    start.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < 20; i++) {
                    store.clear();
                }
            }));
            start.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(store.size()).isLessThanOrEqualTo(64);
        assertThat(store.getEvictionCount()).isGreaterThanOrEqualTo(0L);
    }

    @Test
    void invalidInputs_throwIllegalArgumentException() {
        assertThatThrownBy(() -> new BoundedAccountStateStore(0, 60L, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BoundedAccountStateStore(100, 0L, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BoundedAccountStateStore(100, SlidingWindowTracker.MAX_WINDOW_SECONDS + 1, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BoundedAccountStateStore(100, 60L, 0))
                .isInstanceOf(IllegalArgumentException.class);

        BoundedAccountStateStore store = new BoundedAccountStateStore(100, 60L, 100);
        assertThatThrownBy(() -> store.getOrCreate(null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.getOrCreate("   ")).isInstanceOf(IllegalArgumentException.class);
    }
}
