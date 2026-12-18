package com.cashflow.v3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.v3.config.RuleConfigCache;
import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.AuditLog;
import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.generator.MockTransactionGenerator;
import com.cashflow.v3.messaging.TransactionKafkaConsumer;
import com.cashflow.v3.messaging.TransactionKafkaProducer;
import com.cashflow.v3.processor.AuditOrchestrationService;
import com.cashflow.v3.processor.BatchAlreadyRunningException;
import com.cashflow.v3.processor.BatchSnapshot;
import com.cashflow.v3.processor.BatchStateManager;
import com.cashflow.v3.processor.BatchStatus;
import com.cashflow.v3.processor.TransactionProcessor;
import com.cashflow.v3.repository.AlertEventBatchRepository;
import com.cashflow.v3.repository.AuditLogRepository;
import com.cashflow.v3.repository.LimitConfigRepository;
import com.cashflow.v3.rule.AuditRule;
import com.cashflow.v3.rule.CumulativeLimitRule;
import com.cashflow.v3.rule.MuleAccountRule;
import com.cashflow.v3.rule.RuleEngine;
import com.cashflow.v3.rule.SingleLimitRule;
import com.cashflow.v3.rule.SlidingLimitRule;
import com.cashflow.v3.state.AccountState;
import com.cashflow.v3.state.BoundedIdempotencyStore;
import com.cashflow.v3.state.SlidingWindowTracker;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ParameterizedPreparedStatementSetter;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

class RedTeamBreakTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 10, 0);
    private static final BigDecimal MAX_DECIMAL_19_2 = new BigDecimal("99999999999999999.99");

    @Test
    void critical1_bigDecimalDosBombAndSqlDecimalOverflow_doNotOomOrCrashBatch() {
        // 1a. 1E+1000000000 DoS bomb in SingleLimitRule must NOT allocate 1B-char string / OOM
        BigDecimal oomBomb = new BigDecimal("1E+1000000000");
        LimitConfig singleCfg = cfg(RuleCode.SINGLE_LIMIT, "1000000000.00");
        TransactionEvent bombEvent = new TransactionEvent("TXN-BOMB", "ACC-BOMB", oomBomb, T0, "VND", Direction.OUT);
        AccountState bombState = new AccountState("ACC-BOMB", 60, 100);

        Optional<AlertEvent> bombAlert = new SingleLimitRule().evaluate(bombEvent, bombState, singleCfg);
        assertThat(bombAlert).isPresent();
        assertThat(bombAlert.get().getDescription().length()).isLessThanOrEqualTo(500);
        assertThat(bombAlert.get().getViolatedAmount()).isLessThanOrEqualTo(MAX_DECIMAL_19_2);

        // 1b. TransactionProcessor rejects amounts exceeding DECIMAL(19,2) or extreme scale DoS bombs
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());

        BatchStateManager bsm = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = createProcessor(bsm, alertRepo, 1_000, 1_000, defaultRules());
        bsm.tryStartBatch("BATCH-DEC-BOMB", 3);

        processor.processBatch(List.of(
                new TransactionEvent("TXN-OVER", "ACC-1", new BigDecimal("1E+20"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-SCALE", "ACC-1", new BigDecimal("1E-10000000"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-OK", "ACC-1", new BigDecimal("100000.00"), T0, "VND", Direction.OUT)
        ));

        BatchSnapshot snap = bsm.getSnapshot();
        assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(snap.processedCount()).isEqualTo(1);
        assertThat(snap.skippedCount()).isEqualTo(2);
        verify(alertRepo, never()).batchInsert(anyList());

        // 1c. AlertEventBatchRepository rejects SQL Server column & DECIMAL(19,2) / DATETIME2 overflows
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        AlertEventBatchRepository realAlertRepo = new AlertEventBatchRepository(jdbcTemplate, 1000);

        AlertEvent overflowAmount = validAlertBuilder().violatedAmount(new BigDecimal("999999999999999999.99")).build();
        AlertEvent oversizedTxId = validAlertBuilder().transactionId("T".repeat(101)).build();
        AlertEvent oversizedDesc = validAlertBuilder().description("D".repeat(501)).build();
        AlertEvent invalidYear = validAlertBuilder().eventTimestamp(LocalDateTime.of(10000, 1, 1, 8, 0)).build();

        assertThatThrownBy(() -> realAlertRepo.batchInsert(List.of(overflowAmount))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> realAlertRepo.batchInsert(List.of(oversizedTxId))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> realAlertRepo.batchInsert(List.of(oversizedDesc))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> realAlertRepo.batchInsert(List.of(invalidYear))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void critical2_throwingCustomOcpRule_isIsolatedAndNeverPoisonsIdempotencyOrHangsBatch() {
        AuditRule buggyCustomRule = new AuditRule() {
            @Override
            public RuleCode getRuleCode() {
                return RuleCode.CUMULATIVE_LIMIT;
            }

            @Override
            public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config) {
                if ("TXN-2".equals(event.transactionId())) {
                    throw new IllegalStateException("Unexpected bug in custom OCP rule");
                }
                return Optional.empty();
            }
        };

        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        List<AlertEvent> persisted = new ArrayList<>();
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> {
            List<AlertEvent> list = inv.getArgument(0);
            persisted.addAll(list);
            return list.size();
        });

        BatchStateManager bsm = new BatchStateManager(auditLogRepo);
        List<AuditRule> rules = List.of(new SingleLimitRule(), buggyCustomRule, new SlidingLimitRule());
        TransactionProcessor processor = createProcessor(bsm, alertRepo, 1_000, 1_000, rules);
        bsm.tryStartBatch("BATCH-BUGGY-RULE", 4);

        List<TransactionEvent> batch = List.of(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1500000000.00"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-2", "ACC-2", new BigDecimal("1500000000.00"), T0.plusSeconds(1), "VND", Direction.OUT),
                new TransactionEvent("TXN-3", "ACC-3", new BigDecimal("100000.00"), T0.plusSeconds(2), "VND", Direction.OUT),
                new TransactionEvent("TXN-4", "ACC-4", new BigDecimal("100000.00"), T0.plusSeconds(3), "VND", Direction.OUT)
        );

        assertThatCode(() -> processor.processBatch(batch)).doesNotThrowAnyException();

        BatchSnapshot snap = bsm.getSnapshot();
        assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(snap.processedCount()).isEqualTo(4);
        assertThat(snap.totalSeenCount()).isEqualTo(4);
        // Both TXN-1 and TXN-2 still trigger SINGLE_LIMIT + SLIDING_LIMIT despite buggyCustomRule throwing on TXN-2!
        assertThat(persisted).hasSize(4);
    }

    @Test
    void critical2b_fatalErrorOrIllegalArgDuringDbFlush_failsFastAndMarksBatchFailed() {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        when(alertRepo.batchInsert(anyList())).thenThrow(new AssertionError("Simulated JVM/DB fatal error"));

        BatchStateManager bsm = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = createProcessor(bsm, alertRepo, 1_000, 1_000, defaultRules());
        bsm.tryStartBatch("BATCH-FATAL-ERR", 1);

        TransactionEvent violation = new TransactionEvent("TXN-E1", "ACC-E1", new BigDecimal("1500000000.00"), T0, "VND", Direction.OUT);
        assertThatThrownBy(() -> processor.processBatch(List.of(violation))).isInstanceOf(AssertionError.class);

        assertThat(bsm.getSnapshot().status()).isEqualTo(BatchStatus.FAILED);
        verify(alertRepo, times(1)).batchInsert(anyList());

        // Non-transient IllegalArgumentException also fails fast without pointless retries
        AlertEventBatchRepository alertRepo2 = mock(AlertEventBatchRepository.class);
        when(alertRepo2.batchInsert(anyList())).thenThrow(new IllegalArgumentException("Invalid alert payload"));
        BatchStateManager bsm2 = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor2 = createProcessor(bsm2, alertRepo2, 1_000, 1_000, defaultRules());
        bsm2.tryStartBatch("BATCH-IAE", 1);

        assertThatThrownBy(() -> processor2.processBatch(List.of(violation))).isInstanceOf(IllegalArgumentException.class);
        assertThat(bsm2.getSnapshot().status()).isEqualTo(BatchStatus.FAILED);
        verify(alertRepo2, times(1)).batchInsert(anyList());
    }

    @Test
    void high3_slidingWindowTracker_handlesLocalDateTimeMinAndRejectsAbsurdWindowSeconds() {
        assertThatThrownBy(() -> new SlidingWindowTracker(Long.MAX_VALUE, 100))
                .isInstanceOf(IllegalArgumentException.class);

        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 100);
        BigDecimal sum = tracker.recordAndGetSum(LocalDateTime.MIN, new BigDecimal("100.00"));
        assertThat(sum).isEqualByComparingTo("100.00");

        // Processor skips out-of-DATETIME2 year timestamps (year 0 or year 10000)
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        BatchStateManager bsm = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = createProcessor(bsm, alertRepo, 1_000, 1_000, defaultRules());
        bsm.tryStartBatch("BATCH-DATE", 2);

        processor.processBatch(List.of(
                new TransactionEvent("TXN-Y10000", "ACC-D1", new BigDecimal("1500000000.00"), LocalDateTime.of(10000, 1, 1, 8, 30), "VND", Direction.OUT),
                new TransactionEvent("TXN-Y0", "ACC-D2", new BigDecimal("1500000000.00"), LocalDateTime.of(0, 1, 1, 8, 30), "VND", Direction.OUT)
        ));

        assertThat(bsm.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(bsm.getSnapshot().skippedCount()).isEqualTo(2);
        assertThat(bsm.getSnapshot().processedCount()).isEqualTo(0);
        verify(alertRepo, never()).batchInsert(anyList());
    }

    @Test
    void high4_smallMaxSizeAndMaxAccounts_doNotStarveShardsOrFireDuplicateOncePerShiftAlerts() {
        // BoundedIdempotencyStore(64): 20 unique IDs must ALL be remembered with zero premature eviction
        BoundedIdempotencyStore store = new BoundedIdempotencyStore(64);
        for (int i = 0; i < 20; i++) {
            assertThat(store.markIfNew("TXN-" + i)).isTrue();
        }
        for (int i = 0; i < 20; i++) {
            assertThat(store.markIfNew("TXN-" + i))
                    .as("TXN-%d must NOT be prematurely evicted at 20/64 utilization", i)
                    .isFalse();
        }

        // TransactionProcessor(maxAccounts = 64): ACC-0 must NOT be evicted after only 20 other accounts
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        List<AlertEvent> alerts = new ArrayList<>();
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> {
            List<AlertEvent> list = inv.getArgument(0);
            alerts.addAll(list);
            return list.size();
        });

        BatchStateManager bsm = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = createProcessor(bsm, alertRepo, 1_000, 64, defaultRules());
        bsm.tryStartBatch("BATCH-SHARD-64", 22);

        List<TransactionEvent> events = new ArrayList<>();
        events.add(new TransactionEvent("TXN-A0-1", "ACC-0", new BigDecimal("1500000000.00"), T0, "VND", Direction.OUT));
        for (int i = 1; i <= 20; i++) {
            events.add(new TransactionEvent("TXN-OTHER-" + i, "ACC-" + i, new BigDecimal("100000.00"), T0.plusSeconds(1), "VND", Direction.OUT));
        }
        events.add(new TransactionEvent("TXN-A0-2", "ACC-0", new BigDecimal("1500000000.00"), T0.plusSeconds(5), "VND", Direction.OUT));

        processor.processBatch(events);

        long slidingAlertsForAcc0 = alerts.stream()
                .filter(a -> "ACC-0".equals(a.getAccountId()) && a.getRuleCode() == RuleCode.SLIDING_LIMIT)
                .count();
        assertThat(slidingAlertsForAcc0).isEqualTo(1);
    }

    @Test
    void high5_whitespacePaddedAccountIdAndTransactionId_normalizedToPreventEvasionAndBypass() {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        List<AlertEvent> alerts = new ArrayList<>();
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> {
            List<AlertEvent> list = inv.getArgument(0);
            alerts.addAll(list);
            return list.size();
        });

        BatchStateManager bsm = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = createProcessor(bsm, alertRepo, 1_000, 1_000, defaultRules());
        bsm.tryStartBatch("BATCH-TRIM", 3);

        processor.processBatch(List.of(
                // Two 500M OUT on "ACC-PAD" vs " ACC-PAD " must combine to 1.0B > 800M (SLIDING_LIMIT)
                new TransactionEvent("TXN-PAD-1", "ACC-PAD", new BigDecimal("500000000.00"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-PAD-2", " ACC-PAD ", new BigDecimal("500000000.00"), T0.plusSeconds(5), "VND", Direction.OUT),
                // Duplicate txId with surrounding spaces must be deduplicated
                new TransactionEvent("TXN-DUP", "ACC-X", new BigDecimal("100000.00"), T0.plusSeconds(6), "VND", Direction.OUT),
                new TransactionEvent(" TXN-DUP ", "ACC-X", new BigDecimal("100000.00"), T0.plusSeconds(6), "VND", Direction.OUT)
        ));

        BatchSnapshot snap = bsm.getSnapshot();
        assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(snap.processedCount()).isEqualTo(3);
        assertThat(snap.skippedCount()).isEqualTo(1);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.getFirst().getRuleCode()).isEqualTo(RuleCode.SLIDING_LIMIT);
        assertThat(alerts.getFirst().getAccountId()).isEqualTo("ACC-PAD");
    }

    @Test
    void mediumReviewFix_unicodeWhitespaceNormalizedAndStartupBoundsEnforced() {
        AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        List<AlertEvent> alerts = new ArrayList<>();
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> {
            List<AlertEvent> list = inv.getArgument(0);
            alerts.addAll(list);
            return list.size();
        });

        BatchStateManager bsm = new BatchStateManager(auditLogRepo);
        TransactionProcessor processor = createProcessor(bsm, alertRepo, 1_000, 1_000, defaultRules());
        bsm.tryStartBatch("BATCH-UNI", 4);

        // Unicode ideographic space \u3000 must be skipped cleanly (never crash AccountState/IdempotencyStore)
        // and \u3000-padded accountId must merge with plain accountId
        assertThatCode(() -> processor.processBatch(List.of(
                new TransactionEvent("\u3000", "ACC-OK", new BigDecimal("100.00"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-UNI-BAD", "\u3000", new BigDecimal("100.00"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-UNI-1", "ACC-UNI", new BigDecimal("500000000.00"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-UNI-2", "\u3000ACC-UNI\u3000", new BigDecimal("500000000.00"), T0.plusSeconds(5), "VND", Direction.OUT)
        ))).doesNotThrowAnyException();

        BatchSnapshot snap = bsm.getSnapshot();
        assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(snap.skippedCount()).isEqualTo(2);
        assertThat(snap.processedCount()).isEqualTo(2);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.getFirst().getRuleCode()).isEqualTo(RuleCode.SLIDING_LIMIT);
        assertThat(alerts.getFirst().getAccountId()).isEqualTo("ACC-UNI");

        // Startup fail-fast on absurd slidingWindowSeconds
        LimitConfigRepository limitRepo = mock(LimitConfigRepository.class);
        assertThatThrownBy(() -> new TransactionProcessor(
                bsm, new BoundedIdempotencyStore(100), new RuleEngine(defaultRules(), new RuleConfigCache(limitRepo)),
                alertRepo, "08:00:00", "09:00:00", SlidingWindowTracker.MAX_WINDOW_SECONDS + 1, 100, 100
        )).isInstanceOf(IllegalArgumentException.class);

        // createdAt year out of SQL Server DATETIME2 range rejected
        AlertEventBatchRepository realAlertRepo = new AlertEventBatchRepository(mock(JdbcTemplate.class), 1000);
        AlertEvent badCreatedAt = validAlertBuilder().createdAt(LocalDateTime.of(10000, 1, 1, 8, 0)).build();
        assertThatThrownBy(() -> realAlertRepo.batchInsert(List.of(badCreatedAt)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void medium6_batchStateManager_concurrentRecordOutcomeAndFinalize_neverProducesTornCounters() throws Exception {
        for (int round = 0; round < 30; round++) {
            AtomicReference<AuditLog> savedLog = new AtomicReference<>();
            AuditLogRepository auditLogRepo = mock(AuditLogRepository.class);
            doAnswer(inv -> {
                AuditLog log = inv.getArgument(0);
                savedLog.set(log);
                return log;
            }).when(auditLogRepo).save(any(AuditLog.class));

            BatchStateManager bsm = new BatchStateManager(auditLogRepo);
            long gen = bsm.tryStartBatch("BATCH-TORN-" + round, 100);

            int threads = 4;
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            try {
                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    final int idx = t;
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        try {
                            go.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        if (idx < 2) {
                            bsm.recordBatchOutcome(gen, 50, 0, 5, 50);
                        } else {
                            // Extra concurrent outcome arriving near finalization boundary
                            bsm.recordBatchOutcome(gen, 0, 3, 0, 0);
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

            BatchSnapshot snap = bsm.getSnapshot();
            assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
            assertThat(savedLog.get()).isNotNull();
            assertThat(savedLog.get().getTotalTransactions()).isEqualTo(snap.processedCount());
            assertThat(savedLog.get().getTotalAlerts()).isEqualTo(snap.alertCount());
        }
    }

    @Test
    void hardening_kafkaConsumer_allPoisonIndex0AndTombstoneTopologies() throws Exception {
        TransactionProcessor processor = mock(TransactionProcessor.class);
        TransactionKafkaConsumer consumer = new TransactionKafkaConsumer(processor);

        ConsumerRecord<Object, Object> poison0 = poisonRecord(0, 10);
        ConsumerRecord<Object, Object> poison1 = poisonRecord(0, 11);
        ConsumerRecord<Object, Object> valid1 = new ConsumerRecord<>("cashflow-transactions", 0, 12, "ACC-1",
                new TransactionEvent("TXN-V1", "ACC-1", new BigDecimal("100.00"), T0, "VND", Direction.OUT));
        ConsumerRecord<Object, Object> tombstone = new ConsumerRecord<>("cashflow-transactions", 0, 13, "ACC-1", null);
        ConsumerRecord<Object, Object> nullKeyValid = new ConsumerRecord<>("cashflow-transactions", 0, 14, null,
                new TransactionEvent("TXN-NK", "ACC-NK", new BigDecimal("100.00"), T0, "VND", Direction.OUT));

        // Poison at index 0 must NOT invoke processBatch before throwing
        assertThatThrownBy(() -> consumer.consumeBatch(List.of(poison0, valid1)))
                .isInstanceOf(BatchListenerFailedException.class);
        verify(processor, never()).processBatch(anyList());

        // All-poison batch throws on index 0 without invoking processBatch
        assertThatThrownBy(() -> consumer.consumeBatch(List.of(poison0, poison1)))
                .isInstanceOf(BatchListenerFailedException.class);
        verify(processor, never()).processBatch(anyList());

        // Tombstone (null value without deser header) is forwarded cleanly as null dirty entry alongside valid events
        consumer.consumeBatch(List.of(valid1, tombstone));
        verify(processor, times(1)).processBatch(Arrays.asList((TransactionEvent) valid1.value(), null));

        // Valid TransactionEvent with null Kafka key is still processed cleanly
        consumer.consumeBatch(List.of(nullKeyValid));
        verify(processor, times(1)).processBatch(List.of((TransactionEvent) nullKeyValid.value()));
    }

    @Test
    void hardening_slidingWindowTracker_maxEntriesWhenNewEventIsOlderThanHeapMin_zeroDrift() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 2);
        assertThat(tracker.recordAndGetSum(T0.plusSeconds(30), new BigDecimal("100.00"))).isEqualByComparingTo("100.00");
        assertThat(tracker.recordAndGetSum(T0.plusSeconds(40), new BigDecimal("200.00"))).isEqualByComparingTo("300.00");
        // In-window (40 - 10 = 30s <= 60s) but older than both entries in full heap -> immediately evicted cleanly
        assertThat(tracker.recordAndGetSum(T0.plusSeconds(10), new BigDecimal("50.00"))).isEqualByComparingTo("300.00");
        assertThat(tracker.size()).isEqualTo(2);
    }

    @Test
    void hardening_mockTransactionGenerator_exactCutpointsBelow35AndMultiChunkAlertBatch() {
        MockTransactionGenerator generator = new MockTransactionGenerator();
        for (long count : new long[]{1, 2, 15, 16, 34, 35}) {
            List<TransactionEvent> collected = new ArrayList<>();
            long generated = generator.generateAndStream(count, "CUT" + count, collected::add);
            assertThat(generated).isEqualTo(count);
            assertThat(collected).hasSize((int) count);
        }

        // Multi-chunk AlertEventBatchRepository (2,500 alerts with batchSize = 1000)
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        AlertEventBatchRepository repo = new AlertEventBatchRepository(jdbcTemplate, 1000);
        List<AlertEvent> alerts = new ArrayList<>(2500);
        for (int i = 0; i < 2500; i++) {
            alerts.add(validAlertBuilder().transactionId("TXN-C-" + i).build());
        }
        assertThat(repo.batchInsert(alerts)).isEqualTo(2500);
        verify(jdbcTemplate, times(1)).batchUpdate(
                anyString(), anyList(), org.mockito.ArgumentMatchers.eq(1000),
                any(ParameterizedPreparedStatementSetter.class)
        );
    }

    @Test
    void hardening_auditOrchestration_concurrentReloadAndStart_zeroDeadlock() throws Exception {
        LimitConfigRepository limitRepo = mock(LimitConfigRepository.class);
        when(limitRepo.findAll()).thenReturn(List.of(
                cfg(RuleCode.SINGLE_LIMIT, "1000000000.00"),
                cfg(RuleCode.SLIDING_LIMIT, "800000000.00"),
                cfg(RuleCode.CUMULATIVE_LIMIT, "5000000000.00"),
                cfg(RuleCode.MULE_ACCOUNT, "5000000000.00")
        ));
        RuleConfigCache cache = new RuleConfigCache(limitRepo);
        BatchStateManager bsm = new BatchStateManager(mock(AuditLogRepository.class));
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());
        TransactionProcessor processor = new TransactionProcessor(
                bsm, new BoundedIdempotencyStore(1_000), new RuleEngine(defaultRules(), cache),
                alertRepo, "08:00:00", "09:00:00", 60, 1_000, 100
        );
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenAnswer(inv -> {
            processor.processBatch(List.of(inv.getArgument(2)));
            return CompletableFuture.completedFuture(mock(SendResult.class));
        });
        TransactionKafkaProducer producer = new TransactionKafkaProducer(kafkaTemplate, "cashflow-transactions");
        AuditOrchestrationService service = new AuditOrchestrationService(
                bsm, cache, processor, new MockTransactionGenerator(), producer, Runnable::run
        );

        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 2; t++) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 40; i++) {
                        service.reloadConfigs();
                    }
                }));
            }
            for (int t = 0; t < 2; t++) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 15; i++) {
                        try {
                            service.startAudit("DEADLOCK-" + i, 5);
                        } catch (BatchAlreadyRunningException ignored) {
                            // Expected when another thread is active
                        }
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(service.getActiveConfigs()).hasSize(4);
    }

    private TransactionProcessor createProcessor(
            BatchStateManager bsm,
            AlertEventBatchRepository alertRepo,
            int idempotencySize,
            int maxAccounts,
            List<AuditRule> rules
    ) {
        LimitConfigRepository limitRepo = mock(LimitConfigRepository.class);
        when(limitRepo.findAll()).thenReturn(List.of(
                cfg(RuleCode.SINGLE_LIMIT, "1000000000.00"),
                cfg(RuleCode.SLIDING_LIMIT, "800000000.00"),
                cfg(RuleCode.CUMULATIVE_LIMIT, "5000000000.00"),
                cfg(RuleCode.MULE_ACCOUNT, "5000000000.00")
        ));
        RuleConfigCache cache = new RuleConfigCache(limitRepo);
        cache.reload();
        return new TransactionProcessor(
                bsm,
                new BoundedIdempotencyStore(idempotencySize),
                new RuleEngine(rules, cache),
                alertRepo,
                "08:00:00", "09:00:00", 60, maxAccounts, 1_000, 2, 0L
        );
    }

    private List<AuditRule> defaultRules() {
        return List.of(new SingleLimitRule(), new SlidingLimitRule(), new CumulativeLimitRule(), new MuleAccountRule());
    }

    private LimitConfig cfg(RuleCode code, String threshold) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(true)
                .description("Rule " + code)
                .updatedAt(T0)
                .build();
    }

    private AlertEvent.AlertEventBuilder validAlertBuilder() {
        return AlertEvent.builder()
                .batchName("BATCH-VALID")
                .transactionId("TXN-VALID")
                .accountId("ACC-VALID")
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .violatedAmount(new BigDecimal("1500000000.00"))
                .thresholdAmount(new BigDecimal("1000000000.00"))
                .description("Test alert")
                .status("OPEN")
                .eventTimestamp(T0)
                .createdAt(T0);
    }

    private ConsumerRecord<Object, Object> poisonRecord(int partition, long offset) {
        JacksonJsonDeserializer<TransactionEvent> delegate = new JacksonJsonDeserializer<>(TransactionEvent.class);
        delegate.configure(Map.of(
                JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.cashflow.v3.domain",
                JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false
        ), false);
        try (ErrorHandlingDeserializer<TransactionEvent> deserializer = new ErrorHandlingDeserializer<>(delegate)) {
            RecordHeaders headers = new RecordHeaders();
            Object deserialized = deserializer.deserialize(
                    "cashflow-transactions", headers, "{corrupted-json".getBytes(StandardCharsets.UTF_8)
            );
            ConsumerRecord<Object, Object> record = new ConsumerRecord<>(
                    "cashflow-transactions", partition, offset, "ACC-P", deserialized
            );
            headers.forEach(h -> record.headers().add(h));
            return record;
        }
    }
}
