package com.cashflow.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.config.RuleConfigCache;
import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.AuditLog;
import com.cashflow.domain.Direction;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.repository.AlertEventBatchRepository;
import com.cashflow.repository.AuditLogRepository;
import com.cashflow.repository.LimitConfigRepository;
import com.cashflow.rule.CumulativeLimitRule;
import com.cashflow.rule.MuleAccountRule;
import com.cashflow.rule.RuleEngine;
import com.cashflow.rule.SingleLimitRule;
import com.cashflow.rule.SlidingLimitRule;
import com.cashflow.state.BoundedIdempotencyStore;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;

class Phase4ProcessorBreakTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 10, 0);

    @Test
    void multiThreadedFinalization_withArtificialDbLatency_flushesAllAlertsBeforeSavingSingleAuditLog() throws Exception {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertBatchRepo = mock(AlertEventBatchRepository.class);
        RuleConfigCache cache = realLoadedCache(mock(LimitConfigRepository.class));

        AtomicLong persistedAlertsCount = new AtomicLong(0);
        AtomicLong persistedAlertsSeenAtAuditSave = new AtomicLong(-1);
        AtomicInteger batchInsertCounter = new AtomicInteger(0);

        when(alertBatchRepo.batchInsert(anyList())).thenAnswer(inv -> {
            List<?> alerts = inv.getArgument(0);
            int callNum = batchInsertCounter.incrementAndGet();
            // Inject asymmetric DB latency across threads to force finalize race condition
            Thread.sleep(callNum % 2 == 0 ? 30L : 5L);
            persistedAlertsCount.addAndGet(alerts.size());
            return alerts.size();
        });

        when(auditLogRepo.save(any(AuditLog.class))).thenAnswer(inv -> {
            persistedAlertsSeenAtAuditSave.set(persistedAlertsCount.get());
            return inv.getArgument(0);
        });

        BatchStateManager batchStateManager = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = new TransactionProcessor(
                batchStateManager,
                new BoundedIdempotencyStore(100_000),
                ruleEngine(cache),
                alertBatchRepo,
                "08:00:00",
                "09:00:00",
                60,
                100_000,
                1_000,
                2,
                0L
        );

        int threads = 4;
        int txPerThread = 50; // 200 total; each thread uses distinct accounts
        int totalExpected = threads * txPerThread;
        batchStateManager.tryStartBatch("BATCH-RACE-DB", totalExpected, processor::resetState);

        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int partition = t;
                futures.add(pool.submit(() -> {
                    List<TransactionEvent> partitionBatch = new ArrayList<>(txPerThread);
                    for (int i = 0; i < txPerThread; i++) {
                        // Every 5th tx exceeds SINGLE_LIMIT (1.5B) on a unique account -> triggers SINGLE + SLIDING (2 alerts)
                        boolean huge = (i % 5 == 0);
                        String amount = huge ? "1500000000.00" : "100000.00";
                        String accId = "ACC-P" + partition + "-" + i;
                        partitionBatch.add(new TransactionEvent(
                                "TXN-P" + partition + "-" + i,
                                accId,
                                new BigDecimal(amount),
                                T0.plusSeconds(i),
                                "VND",
                                Direction.OUT
                        ));
                    }
                    ready.countDown();
                    try {
                        go.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    // Split into 2 micro-batches per thread (8 concurrent DB flushes)
                    processor.processBatch(partitionBatch.subList(0, txPerThread / 2));
                    processor.processBatch(partitionBatch.subList(txPerThread / 2, txPerThread));
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        // 4 threads * 10 huge txs per thread * 2 alerts (SINGLE + SLIDING) = 80 alerts
        long expectedAlerts = 4L * 10L * 2L;
        ArgumentCaptor<AuditLog> captor = ArgumentCaptor.forClass(AuditLog.class);
        verify(auditLogRepo, times(1)).save(captor.capture());

        AuditLog savedLog = captor.getValue();
        assertThat(savedLog.getTotalTransactions()).isEqualTo(totalExpected);
        assertThat(savedLog.getTotalAlerts()).isEqualTo(expectedAlerts);
        assertThat(persistedAlertsSeenAtAuditSave.get())
                .as("ALL alert DB inserts must finish BEFORE AuditLog is persisted")
                .isEqualTo(expectedAlerts);
        assertThat(batchStateManager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
    }

    @Test
    void concurrentTryStartBatch_eightThreadsRacing_strictlyOneSucceedsAndSevenGetConflict() throws Exception {
        BatchStateManager manager = new BatchStateManager(mock(AuditLogRepository.class));
        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger started = new AtomicInteger(0);
        AtomicInteger conflicts = new AtomicInteger(0);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        go.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    try {
                        manager.tryStartBatch("BATCH-" + idx, 100);
                        started.incrementAndGet();
                    } catch (BatchAlreadyRunningException ex) {
                        conflicts.incrementAndGet();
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

        assertThat(started.get()).isEqualTo(1);
        assertThat(conflicts.get()).isEqualTo(threads - 1);
    }

    @Test
    void processor_exceedingMaxAccounts_boundsRamStrictly() {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertBatchRepo = mock(AlertEventBatchRepository.class);
        RuleConfigCache cache = realLoadedCache(mock(LimitConfigRepository.class));

        BatchStateManager manager = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = new TransactionProcessor(
                manager,
                new BoundedIdempotencyStore(10_000),
                ruleEngine(cache),
                alertBatchRepo,
                "08:00:00",
                "09:00:00",
                60,
                50,
                100,
                2,
                0L
        );

        manager.tryStartBatch("BATCH-CAP", 200);
        List<TransactionEvent> events = new ArrayList<>(200);
        for (int i = 0; i < 200; i++) {
            events.add(new TransactionEvent("TXN-" + i, "ACC-" + i, new BigDecimal("1000.00"), T0, "VND", Direction.IN));
        }

        processor.processBatch(events);

        assertThat(processor.trackedAccountCount()).isLessThanOrEqualTo(50);
        assertThat(processor.evictedAccountCount()).isGreaterThanOrEqualTo(150L);
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);

        processor.resetState();
        assertThat(processor.trackedAccountCount()).isZero();
        assertThat(processor.evictedAccountCount()).isZero();
    }

    @Test
    void processor_alertBatchInsertTransientFailureThenSucceeds_retriesDbInsertWithoutAlertLoss() {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertBatchRepo = mock(AlertEventBatchRepository.class);
        when(alertBatchRepo.batchInsert(anyList()))
                .thenThrow(new DataAccessResourceFailureException("Transient timeout #1"))
                .thenThrow(new DataAccessResourceFailureException("Transient timeout #2"))
                .thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());

        RuleConfigCache cache = realLoadedCache(mock(LimitConfigRepository.class));
        BatchStateManager manager = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = new TransactionProcessor(
                manager,
                new BoundedIdempotencyStore(10_000),
                ruleEngine(cache),
                alertBatchRepo,
                "08:00:00",
                "09:00:00",
                60,
                1_000,
                100,
                2,
                0L
        );

        manager.tryStartBatch("BATCH-RETRY-OK", 1);
        TransactionEvent huge = new TransactionEvent("TXN-BIG", "ACC-1", new BigDecimal("2000000000.00"), T0, "VND", Direction.OUT);

        processor.processBatch(List.of(huge));

        verify(alertBatchRepo, times(3)).batchInsert(anyList());
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(manager.getSnapshot().processedCount()).isEqualTo(1);
        assertThat(manager.getSnapshot().alertCount()).isEqualTo(2);
        verify(auditLogRepo, times(1)).save(any());
    }

    @Test
    void processor_alertBatchInsertPersistentFailure_marksBatchFailedAndRetryDoesNotDeadlock() {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertBatchRepo = mock(AlertEventBatchRepository.class);
        when(alertBatchRepo.batchInsert(anyList()))
                .thenThrow(new DataAccessResourceFailureException("SQL Server down"));

        RuleConfigCache cache = realLoadedCache(mock(LimitConfigRepository.class));
        BatchStateManager manager = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = new TransactionProcessor(
                manager,
                new BoundedIdempotencyStore(10_000),
                ruleEngine(cache),
                alertBatchRepo,
                "08:00:00",
                "09:00:00",
                60,
                1_000,
                100,
                2,
                0L
        );

        manager.tryStartBatch("BATCH-ERR", 1);
        TransactionEvent huge = new TransactionEvent("TXN-BIG", "ACC-1", new BigDecimal("2000000000.00"), T0, "VND", Direction.OUT);

        assertThatThrownBy(() -> processor.processBatch(List.of(huge)))
                .isInstanceOf(DataAccessResourceFailureException.class);

        // Must transition to FAILED (not stuck in RUNNING!) so Kafka retries drop cleanly and new batches can start
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.FAILED);
        assertThat(manager.getSnapshot().processedCount()).isZero();
        assertThat(manager.getSnapshot().alertCount()).isZero();
        verify(auditLogRepo, times(0)).save(any());

        // Simulated Kafka redelivery of same micro-batch must be ignored cleanly without touching DB or counters
        processor.processBatch(List.of(huge));
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.FAILED);
        assertThat(manager.getSnapshot().skippedCount()).isZero();
    }

    @Test
    void batchStateManager_tryFinalizeRacingWithExternalMarkFailed_preventsSplitBrain() throws Exception {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        CountDownLatch insideAuditSave = new CountDownLatch(1);
        CountDownLatch releaseAuditSave = new CountDownLatch(1);

        when(auditLogRepo.save(any(AuditLog.class))).thenAnswer(inv -> {
            insideAuditSave.countDown();
            releaseAuditSave.await(10, TimeUnit.SECONDS);
            return inv.getArgument(0);
        });

        BatchStateManager manager = new BatchStateManager(auditLogRepo);
        long gen = manager.tryStartBatch("BATCH-SPLIT", 1);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> finalizer = pool.submit(() -> manager.recordBatchOutcome(gen, 1, 0, 0, 1));
            assertThat(insideAuditSave.await(5, TimeUnit.SECONDS)).isTrue();

            // While AUDIT_LOG(SUCCESS) is mid-save, external markFailed races in -> MUST be ignored!
            manager.markFailed(gen, "Late async producer signal");
            assertThat(manager.getSnapshot().status())
                    .as("External markFailed must not overwrite an in-flight tryFinalize()")
                    .isEqualTo(BatchStatus.RUNNING);

            releaseAuditSave.countDown();
            finalizer.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(manager.getSnapshot().failureReason()).isNull();
    }

    @Test
    void processor_sameAccountMultiThreadedContention_exactTotalsAndSingleOncePerShiftAlert() throws Exception {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertBatchRepo = mock(AlertEventBatchRepository.class);
        when(alertBatchRepo.batchInsert(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());
        RuleConfigCache cache = realLoadedCache(mock(LimitConfigRepository.class));

        BatchStateManager manager = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = new TransactionProcessor(
                manager,
                new BoundedIdempotencyStore(100_000),
                ruleEngine(cache),
                alertBatchRepo,
                "08:00:00",
                "09:00:00",
                60,
                10_000,
                10_000,
                2,
                0L
        );

        int threads = 4;
        int txPerThread = 25; // 100 total OUT x 100M = 10B on SAME account ACC-HOT (all within 25s)
        manager.tryStartBatch("BATCH-SAME-ACC", threads * txPerThread, processor::resetState);

        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    List<TransactionEvent> batch = new ArrayList<>(txPerThread);
                    for (int i = 0; i < txPerThread; i++) {
                        batch.add(new TransactionEvent(
                                "TXN-HOT-" + tid + "-" + i,
                                "ACC-HOT",
                                new BigDecimal("100000000.00"),
                                T0.plusSeconds(i),
                                "VND",
                                Direction.OUT
                        ));
                    }
                    ready.countDown();
                    try {
                        go.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    processor.processBatch(batch);
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        // 100 x 100M = 10B on ACC-HOT -> 0 SINGLE (<1B), strictly 1 SLIDING (>800M), strictly 1 CUMULATIVE (>5B), 0 MULE (IN=0)
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(manager.getSnapshot().processedCount()).isEqualTo(100);
        assertThat(manager.getSnapshot().alertCount()).isEqualTo(2);
    }

    @Test
    void processor_staleWorkerMarkedFailedBeforeDbFlush_doesNotPersistOrphanAlertsIntoDb() throws Exception {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertBatchRepo = mock(AlertEventBatchRepository.class);
        when(alertBatchRepo.batchInsert(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());

        CountDownLatch insideRuleEval = new CountDownLatch(1);
        CountDownLatch releaseRuleEval = new CountDownLatch(1);

        RuleConfigCache cache = realLoadedCache(mock(LimitConfigRepository.class));
        com.cashflow.rule.AuditRule slowRule = new com.cashflow.rule.AuditRule() {
            private final SingleLimitRule delegate = new SingleLimitRule();

            @Override
            public RuleCode getRuleCode() {
                return RuleCode.SINGLE_LIMIT;
            }

            @Override
            public java.util.Optional<AlertEvent> evaluate(TransactionEvent e, com.cashflow.state.AccountState s, LimitConfig c) {
                insideRuleEval.countDown();
                try {
                    releaseRuleEval.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                return delegate.evaluate(e, s, c);
            }
        };

        BatchStateManager manager = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = new TransactionProcessor(
                manager,
                new BoundedIdempotencyStore(10_000),
                new RuleEngine(List.of(slowRule), cache),
                alertBatchRepo,
                "08:00:00",
                "09:00:00",
                60,
                1_000,
                100,
                2,
                0L
        );

        long gen1 = manager.tryStartBatch("BATCH-ORPHAN", 1);
        TransactionEvent huge = new TransactionEvent("TXN-ORPHAN", "ACC-1", new BigDecimal("2000000000.00"), T0, "VND", Direction.OUT);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> worker = pool.submit(() -> processor.processBatch(List.of(huge)));
            assertThat(insideRuleEval.await(5, TimeUnit.SECONDS)).isTrue();

            // Batch fails while worker is in-flight, and Batch 2 starts with resetState()
            manager.markFailed(gen1, "Producer failed");
            Future<?> starter = pool.submit(() -> manager.tryStartBatch("BATCH-NEXT", 1, processor::resetState));

            // Release gen1 worker; resetState() must wait until gen1 exits readLock, and gen1 must NOT persist orphan alert!
            releaseRuleEval.countDown();
            worker.get(10, TimeUnit.SECONDS);
            starter.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        // Gen 1 must NOT have written orphan alerts to DB
        verify(alertBatchRepo, times(0)).batchInsert(anyList());
        // Gen 2 state must be clean (0 tracked accounts, 0 counters)
        assertThat(processor.trackedAccountCount()).isZero();
        assertThat(manager.getSnapshot().batchName()).isEqualTo("BATCH-NEXT");
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.RUNNING);
        assertThat(manager.getSnapshot().processedCount()).isZero();
    }

    @Test
    void batchStateManager_crossGenerationRapidRestartUnderStaleOutcomes_neverCorruptsNextGeneration() throws Exception {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        BatchStateManager manager = new BatchStateManager(auditLogRepo);

        long gen1 = manager.tryStartBatch("BATCH-GEN1", 10_000);
        CountDownLatch ready = new CountDownLatch(3);
        CountDownLatch go = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            // Two stale threads hammering gen1 outcomes while controller fails gen1 and starts gen2
            Future<?> stale1 = pool.submit(() -> {
                ready.countDown();
                try {
                    go.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < 200; i++) {
                    manager.recordBatchOutcome(gen1, 1, 0, 1, 1);
                }
            });
            Future<?> stale2 = pool.submit(() -> {
                ready.countDown();
                try {
                    go.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < 200; i++) {
                    manager.recordBatchOutcome(gen1, 1, 0, 1, 1);
                }
            });
            Future<Long> restarter = pool.submit(() -> {
                ready.countDown();
                go.await(5, TimeUnit.SECONDS);
                manager.markFailed(gen1, "Gen1 cancelled");
                return manager.tryStartBatch("BATCH-GEN2", 5);
            });

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            long gen2 = restarter.get(10, TimeUnit.SECONDS);
            stale1.get(10, TimeUnit.SECONDS);
            stale2.get(10, TimeUnit.SECONDS);

            // Gen 2 MUST remain untouched by any stale gen 1 threads
            BatchSnapshot snap = manager.getSnapshot();
            assertThat(snap.batchName()).isEqualTo("BATCH-GEN2");
            assertThat(snap.status()).isEqualTo(BatchStatus.RUNNING);
            assertThat(snap.processedCount()).isZero();
            assertThat(snap.alertCount()).isZero();
            assertThat(snap.totalSeenCount()).isZero();
            assertThat(manager.isGenerationActive(gen2)).isTrue();

            // Completing Gen 2 must succeed cleanly
            manager.recordBatchOutcome(gen2, 5, 0, 2, 5);
            assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
            assertThat(manager.getSnapshot().processedCount()).isEqualTo(5);
            assertThat(manager.getSnapshot().alertCount()).isEqualTo(2);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void processor_endToEndAllFourAmlRules_zeroDbConfigQueriesOnHotPathAndExactDetection() {
        LimitConfigRepository limitConfigRepo = mock(LimitConfigRepository.class);
        RuleConfigCache cache = realLoadedCache(limitConfigRepo);
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertBatchRepo = mock(AlertEventBatchRepository.class);

        List<AlertEvent> capturedAlerts = new CopyOnWriteArrayList<>();
        when(alertBatchRepo.batchInsert(anyList())).thenAnswer(inv -> {
            @SuppressWarnings("unchecked")
            List<AlertEvent> batch = inv.getArgument(0);
            capturedAlerts.addAll(batch);
            return batch.size();
        });

        BatchStateManager manager = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = new TransactionProcessor(
                manager,
                new BoundedIdempotencyStore(10_000),
                ruleEngine(cache),
                alertBatchRepo,
                "08:00:00",
                "09:00:00",
                60,
                10_000,
                1_000,
                2,
                0L
        );

        List<TransactionEvent> events = new ArrayList<>();
        // 1. Pure SINGLE_LIMIT (1.5B -> triggers SINGLE + SLIDING on ACC_SINGLE)
        events.add(new TransactionEvent("S1", "ACC_SINGLE", new BigDecimal("1500000000.00"), T0, "VND", Direction.OUT));

        // 2. Out-of-order SLIDING_LIMIT (450M at t+40s, 300M at t+20s, 400M at t+85s => 850M > 800M)
        events.add(new TransactionEvent("SL1", "ACC_SLIDE", new BigDecimal("450000000.00"), T0.plusSeconds(40), "VND", Direction.OUT));
        events.add(new TransactionEvent("SL2", "ACC_SLIDE", new BigDecimal("300000000.00"), T0.plusSeconds(20), "VND", Direction.OUT));
        events.add(new TransactionEvent("SL3", "ACC_SLIDE", new BigDecimal("400000000.00"), T0.plusSeconds(85), "VND", Direction.OUT));

        // 3. Pure CUMULATIVE_LIMIT (9 x 600M spaced 2 mins = 5.4B > 5B)
        for (int i = 0; i < 9; i++) {
            events.add(new TransactionEvent("C" + i, "ACC_CUM", new BigDecimal("600000000.00"), T0.plusMinutes(i * 2L), "VND", Direction.OUT));
        }

        // 4. Pure MULE_ACCOUNT (10 x 500M IN = 5B, 10 x 500M OUT spaced 2 mins = 5B -> 100% >= 90%, NOT > 5B cumulative)
        for (int i = 0; i < 10; i++) {
            events.add(new TransactionEvent("MI" + i, "ACC_MULE", new BigDecimal("500000000.00"), T0.plusMinutes(i * 2L), "VND", Direction.IN));
            events.add(new TransactionEvent("MO" + i, "ACC_MULE", new BigDecimal("500000000.00"), T0.plusMinutes(i * 2L).plusSeconds(30), "VND", Direction.OUT));
        }

        // 5. 1 nanosecond past 09:00:00 => must be skipped
        events.add(new TransactionEvent("LATE1", "ACC_LATE", new BigDecimal("2000000000.00"),
                LocalDateTime.of(2026, 12, 15, 9, 0, 0, 1), "VND", Direction.OUT));

        manager.tryStartBatch("BATCH-E2E", events.size(), processor::resetState);
        processor.processBatch(events);

        // Zero DB queries on LIMIT_CONFIG during processBatch (only the 1 initial reload)
        verify(limitConfigRepo, times(1)).findAll();
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(manager.getSnapshot().processedCount()).isEqualTo(events.size() - 1);
        assertThat(manager.getSnapshot().skippedCount()).isEqualTo(1);
        assertThat(capturedAlerts).extracting(AlertEvent::getRuleCode).contains(
                RuleCode.SINGLE_LIMIT,
                RuleCode.SLIDING_LIMIT,
                RuleCode.CUMULATIVE_LIMIT,
                RuleCode.MULE_ACCOUNT
        );
    }

    private RuleConfigCache realLoadedCache(LimitConfigRepository repo) {
        when(repo.findAll()).thenReturn(List.of(
                cfg(RuleCode.SINGLE_LIMIT, "1000000000.00"),
                cfg(RuleCode.SLIDING_LIMIT, "800000000.00"),
                cfg(RuleCode.CUMULATIVE_LIMIT, "5000000000.00"),
                cfg(RuleCode.MULE_ACCOUNT, "5000000000.00")
        ));
        RuleConfigCache cache = new RuleConfigCache(repo);
        cache.reload();
        return cache;
    }

    private RuleEngine ruleEngine(RuleConfigCache cache) {
        return new RuleEngine(
                List.of(new SingleLimitRule(), new SlidingLimitRule(), new CumulativeLimitRule(),
                        new MuleAccountRule(new BigDecimal("0.90"))),
                cache
        );
    }

    private LimitConfig cfg(RuleCode code, String threshold) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(true)
                .updatedAt(T0)
                .build();
    }
}
