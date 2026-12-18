package com.cashflow.v3.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.cashflow.v3.config.RuleConfigCache;
import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.repository.LimitConfigRepository;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class Phase2StateAndCacheBreakTest {

    private static final LocalDateTime BASE = LocalDateTime.of(2026, 12, 15, 8, 15, 0);

    @Test
    void ruleConfigCache_concurrentReloadsAndReaders_neverObserveEmptyWindow() throws Exception {
        LimitConfigRepository repo = mock(LimitConfigRepository.class);
        List<LimitConfig> fullSet = List.of(
                config(RuleCode.SINGLE_LIMIT, "1000000000.00"),
                config(RuleCode.SLIDING_LIMIT, "800000000.00"),
                config(RuleCode.CUMULATIVE_LIMIT, "5000000000.00"),
                config(RuleCode.MULE_ACCOUNT, "5000000000.00")
        );
        when(repo.findAll()).thenReturn(fullSet);

        RuleConfigCache cache = new RuleConfigCache(repo);
        cache.reload();

        AtomicBoolean reloadDone = new AtomicBoolean(false);
        AtomicInteger emptyObservations = new AtomicInteger(0);
        AtomicLong totalReads = new AtomicLong(0);
        CountDownLatch readyLatch = new CountDownLatch(5);
        CountDownLatch startLatch = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            Future<?> writer = pool.submit(() -> {
                readyLatch.countDown();
                await(startLatch);
                try {
                    for (int i = 0; i < 500; i++) {
                        cache.reload();
                    }
                } finally {
                    reloadDone.set(true);
                }
            });

            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < 4; r++) {
                readers.add(pool.submit(() -> {
                    readyLatch.countDown();
                    await(startLatch);
                    while (!reloadDone.get() && !Thread.currentThread().isInterrupted()) {
                        for (RuleCode code : RuleCode.values()) {
                            Optional<LimitConfig> cfg = cache.getConfig(code);
                            totalReads.incrementAndGet();
                            if (cfg.isEmpty()) {
                                emptyObservations.incrementAndGet();
                            }
                        }
                    }
                }));
            }

            assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();
            startLatch.countDown();
            writer.get(15, TimeUnit.SECONDS);
            for (Future<?> reader : readers) {
                reader.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(totalReads.get())
                .as("Readers must have performed real concurrent reads during reload")
                .isGreaterThan(0L);
        assertThat(emptyObservations.get())
                .as("Readers must NEVER observe an empty window during atomic reload()")
                .isZero();
    }

    @Test
    void ruleConfigCache_concurrentReloads_areSerializedSoOlderReadCannotOverwriteNewerSnapshot() throws Exception {
        LimitConfig v1 = config(RuleCode.SINGLE_LIMIT, "1000000000.00");
        LimitConfig v2 = config(RuleCode.SINGLE_LIMIT, "2000000000.00");

        AtomicInteger activeFindAll = new AtomicInteger(0);
        AtomicInteger maxConcurrentFindAll = new AtomicInteger(0);
        AtomicInteger callSeq = new AtomicInteger(0);

        LimitConfigRepository repo = mock(LimitConfigRepository.class);
        when(repo.findAll()).thenAnswer(inv -> {
            int current = activeFindAll.incrementAndGet();
            maxConcurrentFindAll.accumulateAndGet(current, Math::max);
            int seq = callSeq.incrementAndGet();
            try {
                Thread.sleep(seq == 1 ? 80 : 10);
                return seq == 1 ? List.of(v1) : List.of(v2);
            } finally {
                activeFindAll.decrementAndGet();
            }
        });

        RuleConfigCache cache = new RuleConfigCache(repo);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> f1 = pool.submit(() -> {
                ready.countDown();
                await(go);
                cache.reload();
            });
            Future<?> f2 = pool.submit(() -> {
                ready.countDown();
                await(go);
                cache.reload();
            });
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            f1.get(10, TimeUnit.SECONDS);
            f2.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertThat(maxConcurrentFindAll.get())
                .as("reload() must be serialized so concurrent reloads cannot overwrite newer snapshot with stale data")
                .isEqualTo(1);
        assertThat(cache.getConfig(RuleCode.SINGLE_LIMIT).orElseThrow().getThresholdAmount())
                .isEqualByComparingTo("2000000000.00");
    }

    @Test
    void boundedIdempotencyStore_sequential100kIdsWith20PercentHeadroom_zeroPrematureEvictions() {
        int count = 100_000;
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(120_000);

        for (int i = 0; i < count; i++) {
            String key = String.format("TXN-%07d", i);
            assertThat(store.markIfNew(key)).isTrue();
        }

        assertThat(store.size())
                .as("No live sequential IDs should be prematurely evicted within 1.2x headroom")
                .isEqualTo(count);

        for (int i = 0; i < count; i++) {
            String key = String.format("TXN-%07d", i);
            assertThat(store.markIfNew(key))
                    .as("Previously seen key %s must still be detected as duplicate", key)
                    .isFalse();
        }
    }

    @Test
    void ruleConfigCache_nullRepoOrNullFindAllResult_handledDefensively() {
        assertThatThrownBy(() -> new RuleConfigCache(null))
                .isInstanceOf(IllegalArgumentException.class);

        LimitConfigRepository repo = mock(LimitConfigRepository.class);
        when(repo.findAll()).thenReturn(null);
        RuleConfigCache cache = new RuleConfigCache(repo);

        cache.reload();
        assertThat(cache.getAllConfigs()).isEmpty();
    }

    @Test
    void boundedIdempotencyStore_eightThreadsRacingSameIds_eachIdAcceptedStrictlyOnce() throws Exception {
        int uniqueIds = 500;
        int threads = 8;
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(10_000);
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicInteger acceptedCount = new AtomicInteger(0);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    await(startLatch);
                    for (int i = 0; i < uniqueIds; i++) {
                        if (store.markIfNew("TXN-RACE-" + i)) {
                            acceptedCount.incrementAndGet();
                        }
                    }
                }));
            }
            startLatch.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(acceptedCount.get()).isEqualTo(uniqueIds);
        assertThat(store.size()).isEqualTo(uniqueIds);
    }

    @Test
    void boundedIdempotencyStore_minValueHashCodeKey_doesNotThrowArrayIndexOutOfBounds() {
        // Known Java String whose hashCode() == Integer.MIN_VALUE (-2147483648)
        String minHashKey = "polygenelubricants";
        assertThat(minHashKey.hashCode()).isEqualTo(Integer.MIN_VALUE);

        BoundedIdempotencyStore store = new BoundedIdempotencyStore(1_000);
        assertThat(store.markIfNew(minHashKey)).isTrue();
        assertThat(store.markIfNew(minHashKey)).isFalse();
    }

    @Test
    void slidingWindowTracker_exactCutoffNanosecondBoundaryAndFullWindowJump() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 1000);
        tracker.recordAndGetSum(BASE.plusSeconds(60), new BigDecimal("500.00"));

        // Exactly at watermark - 60s (BASE): MUST be accepted (inclusive)
        assertThat(tracker.recordAndGetSum(BASE, new BigDecimal("200.00")))
                .isEqualByComparingTo("700.00");

        // 1 nanosecond before watermark - 60s: MUST be dropped as too late
        assertThat(tracker.recordAndGetSum(BASE.minusNanos(1), new BigDecimal("9999.00")))
                .isEqualByComparingTo("700.00");
        assertThat(tracker.size()).isEqualTo(2);

        // Jump far forward (> 60s beyond all existing entries): evicts entire heap cleanly
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(300), new BigDecimal("123.45")))
                .isEqualByComparingTo("123.45");
        assertThat(tracker.size()).isEqualTo(1);
    }

    @Test
    void slidingWindowTracker_burstAtSameTimestamp_enforcesMaxEntriesWithoutSumDrift() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 10);

        for (int i = 1; i <= 100; i++) {
            tracker.recordAndGetSum(BASE, new BigDecimal("10.00"));
        }

        assertThat(tracker.size()).isEqualTo(10);
        assertThat(tracker.getCurrentSum()).isEqualByComparingTo("100.00");
    }

    @Test
    void accountState_concurrentUpdatesAndMarkTriggered_noLostUpdatesAndSingleTrigger() throws Exception {
        AccountState state = new AccountState("ACC-CONCURRENT", 60, 10_000);
        int threads = 4;
        int txPerThread = 250;
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicInteger triggerWins = new AtomicInteger(0);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int threadIdx = t;
                tasks.add(() -> {
                    await(startLatch);
                    for (int i = 0; i < txPerThread; i++) {
                        state.recordTransaction(Direction.IN, new BigDecimal("100.00"), BASE.plusSeconds(i % 30));
                        state.recordTransaction(Direction.OUT, new BigDecimal("50.00"), BASE.plusSeconds((i + threadIdx) % 30));
                        if (state.markTriggered(RuleCode.SLIDING_LIMIT)) {
                            triggerWins.incrementAndGet();
                        }
                    }
                    return null;
                });
            }
            List<Future<Void>> futures = new ArrayList<>();
            for (Callable<Void> task : tasks) {
                futures.add(pool.submit(task));
            }
            startLatch.countDown();
            for (Future<Void> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        // 4 * 250 = 1000 IN * 100 = 100,000; 1000 OUT * 50 = 50,000
        assertThat(state.getCumulativeIn()).isEqualByComparingTo("100000.00");
        assertThat(state.getCumulativeOut()).isEqualByComparingTo("50000.00");
        assertThat(state.getCurrentSlidingOutSum()).isEqualByComparingTo("50000.00");
        assertThat(triggerWins.get()).isEqualTo(1);
    }

    private LimitConfig config(RuleCode code, String threshold) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(true)
                .updatedAt(LocalDateTime.now())
                .build();
    }

    private void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
