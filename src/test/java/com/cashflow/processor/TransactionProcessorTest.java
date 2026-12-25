package com.cashflow.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
import com.cashflow.rule.CumulativeLimitRule;
import com.cashflow.rule.MuleAccountRule;
import com.cashflow.rule.RuleEngine;
import com.cashflow.rule.SingleLimitRule;
import com.cashflow.rule.SlidingLimitRule;
import com.cashflow.state.BoundedIdempotencyStore;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class TransactionProcessorTest {

    private AuditLogRepository auditLogRepository;
    private AlertEventBatchRepository alertEventBatchRepository;
    private BatchStateManager batchStateManager;
    private BoundedIdempotencyStore idempotencyStore;
    private TransactionProcessor processor;

    @BeforeEach
    void setUp() {
        auditLogRepository = mock(AuditLogRepository.class);
        alertEventBatchRepository = mock(AlertEventBatchRepository.class);
        when(alertEventBatchRepository.batchInsert(anyList()))
                .thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());

        RuleConfigCache configCache = mock(RuleConfigCache.class);
        when(configCache.getConfig(RuleCode.SINGLE_LIMIT)).thenReturn(Optional.of(config(RuleCode.SINGLE_LIMIT, "1000000000.00")));
        when(configCache.getConfig(RuleCode.SLIDING_LIMIT)).thenReturn(Optional.of(config(RuleCode.SLIDING_LIMIT, "800000000.00")));
        when(configCache.getConfig(RuleCode.CUMULATIVE_LIMIT)).thenReturn(Optional.of(config(RuleCode.CUMULATIVE_LIMIT, "5000000000.00")));
        when(configCache.getConfig(RuleCode.MULE_ACCOUNT)).thenReturn(Optional.of(config(RuleCode.MULE_ACCOUNT, "5000000000.00")));

        RuleEngine ruleEngine = new RuleEngine(
                List.of(new SingleLimitRule(), new SlidingLimitRule(), new CumulativeLimitRule(),
                        new MuleAccountRule(new BigDecimal("0.90"))),
                configCache
        );
        batchStateManager = new BatchStateManager(auditLogRepository);
        idempotencyStore = new BoundedIdempotencyStore(100_000);
        processor = new TransactionProcessor(
                batchStateManager,
                idempotencyStore,
                ruleEngine,
                alertEventBatchRepository,
                "08:00:00",
                "09:00:00",
                60,
                10_000,
                1_000,
                2,
                0L
        );
    }

    @Test
    void processBatch_whenIdle_ignoresAllEventsWithZeroDbWrites() {
        TransactionEvent tx = tx("TXN-STALE", "ACC-1", "2000000000.00", LocalDateTime.of(2026, 12, 15, 8, 15, 0), Direction.OUT);

        processor.processBatch(List.of(tx));

        verify(alertEventBatchRepository, never()).batchInsert(anyList());
        verify(auditLogRepository, never()).save(any());
        assertThat(batchStateManager.getSnapshot().processedCount()).isZero();
        assertThat(processor.trackedAccountCount()).isZero();
    }

    @Test
    void processBatch_exactTimeWindowBoundaries_accepts080000And090000AndSkipsOutside() {
        batchStateManager.tryStartBatch("BATCH-TIME", 4);

        TransactionEvent before = tx("TXN-1", "ACC-T", "1500000000.00", LocalDateTime.of(2026, 12, 15, 7, 59, 59), Direction.OUT);
        TransactionEvent start = tx("TXN-2", "ACC-T", "1500000000.00", LocalDateTime.of(2026, 12, 15, 8, 0, 0), Direction.OUT);
        TransactionEvent end = tx("TXN-3", "ACC-T", "1500000000.00", LocalDateTime.of(2026, 12, 15, 9, 0, 0), Direction.OUT);
        TransactionEvent after = tx("TXN-4", "ACC-T", "1500000000.00", LocalDateTime.of(2026, 12, 15, 9, 0, 1), Direction.OUT);

        processor.processBatch(List.of(before, start, end, after));

        BatchSnapshot snap = batchStateManager.getSnapshot();
        assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(snap.processedCount()).isEqualTo(2);
        assertThat(snap.skippedCount()).isEqualTo(2);
        // start triggers SINGLE_LIMIT + SLIDING_LIMIT (1.5B > 800M); end triggers SINGLE_LIMIT only (SLIDING once/shift)
        assertThat(snap.alertCount()).isEqualTo(3);
    }

    @Test
    void processBatch_duplicateTransactionId_processedStrictlyOnceAndDoesNotPrematurelyFinalize() {
        batchStateManager.tryStartBatch("BATCH-DUP", 2);
        LocalDateTime t = LocalDateTime.of(2026, 12, 15, 8, 10, 0);
        TransactionEvent first = tx("TXN-DUP", "ACC-D", "1500000000.00", t, Direction.OUT);
        TransactionEvent duplicate = tx("TXN-DUP", "ACC-D", "1500000000.00", t, Direction.OUT);

        processor.processBatch(List.of(first, duplicate));

        // Duplicate must NOT advance totalSeenCount to 2 (still waiting for 2nd unique tx)
        assertThat(batchStateManager.getSnapshot().status()).isEqualTo(BatchStatus.RUNNING);
        assertThat(batchStateManager.getSnapshot().processedCount()).isEqualTo(1);
        assertThat(batchStateManager.getSnapshot().skippedCount()).isEqualTo(1);
        assertThat(batchStateManager.getSnapshot().alertCount()).isEqualTo(2); // SINGLE + SLIDING once

        // Send 2nd unique small tx -> completes batch accurately
        processor.processBatch(List.of(tx("TXN-OK", "ACC-D", "1000.00", t.plusSeconds(1), Direction.IN)));
        assertThat(batchStateManager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(batchStateManager.getSnapshot().processedCount()).isEqualTo(2);
        assertThat(batchStateManager.getSnapshot().skippedCount()).isEqualTo(1);
    }

    @Test
    void processBatch_dirtyInputs_skippedSafelyWithoutThrowingNpe() {
        batchStateManager.tryStartBatch("BATCH-DIRTY", 6);
        LocalDateTime t = LocalDateTime.of(2026, 12, 15, 8, 20, 0);

        List<TransactionEvent> dirtyBatch = Arrays.asList(
                null,
                new TransactionEvent("  ", "ACC-1", new BigDecimal("100.00"), t, "VND", Direction.OUT),
                new TransactionEvent("TXN-2", "", new BigDecimal("100.00"), t, "VND", Direction.OUT),
                new TransactionEvent("TXN-3", "ACC-1", BigDecimal.ZERO, t, "VND", Direction.OUT),
                new TransactionEvent("TXN-4", "ACC-1", new BigDecimal("-50.00"), t, "VND", Direction.OUT),
                new TransactionEvent("TXN-5", "ACC-1", new BigDecimal("100.00"), t, "VND", null)
        );

        processor.processBatch(dirtyBatch);

        BatchSnapshot snap = batchStateManager.getSnapshot();
        assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(snap.processedCount()).isZero();
        assertThat(snap.skippedCount()).isEqualTo(6);
        assertThat(snap.alertCount()).isZero();
        verify(alertEventBatchRepository, never()).batchInsert(anyList());
    }

    @Test
    void multiBatchReset_secondRunWithSameDataProducesExactSameResultAsFirstRun() {
        LocalDateTime t = LocalDateTime.of(2026, 12, 15, 8, 15, 0);
        TransactionEvent tx1 = tx("TXN-SAME-1", "ACC-R", "1500000000.00", t, Direction.OUT);

        // Batch 1
        batchStateManager.tryStartBatch("BATCH-1", 1, processor::resetState);
        processor.processBatch(List.of(tx1));
        assertThat(batchStateManager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(batchStateManager.getSnapshot().processedCount()).isEqualTo(1);
        assertThat(batchStateManager.getSnapshot().alertCount()).isEqualTo(2);

        // Batch 2 with identical transactionId & accountId
        batchStateManager.tryStartBatch("BATCH-2", 1, processor::resetState);
        processor.processBatch(List.of(tx1));
        assertThat(batchStateManager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(batchStateManager.getSnapshot().processedCount()).isEqualTo(1);
        assertThat(batchStateManager.getSnapshot().alertCount()).isEqualTo(2);

        ArgumentCaptor<AuditLog> captor = ArgumentCaptor.forClass(AuditLog.class);
        verify(auditLogRepository, times(2)).save(captor.capture());
        assertThat(captor.getAllValues()).extracting(AuditLog::getBatchName)
                .containsExactly("BATCH-1", "BATCH-2");
    }

    @Test
    void processBatch_nullOrEmptyBatchAndInvalidDirtyFields_handledSafely() {
        batchStateManager.tryStartBatch("BATCH-DIRTY-EXTRA", 4);
        processor.processBatch(null);
        processor.processBatch(List.of());

        LocalDateTime t = LocalDateTime.of(2026, 12, 15, 8, 25, 0);
        List<TransactionEvent> invalidEvents = List.of(
                new TransactionEvent("T".repeat(101), "ACC-1", new BigDecimal("100.00"), t, "VND", Direction.OUT),
                new TransactionEvent("TXN-NULL-AMT", "ACC-1", null, t, "VND", Direction.OUT),
                new TransactionEvent("TXN-NULL-TS", "ACC-1", new BigDecimal("100.00"), null, "VND", Direction.OUT),
                new TransactionEvent("TXN-BLANK-CUR", "ACC-1", new BigDecimal("100.00"), t, "   ", Direction.OUT)
        );
        processor.processBatch(invalidEvents);

        BatchSnapshot snap = batchStateManager.getSnapshot();
        assertThat(snap.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(snap.processedCount()).isZero();
        assertThat(snap.skippedCount()).isEqualTo(4);
    }

    @Test
    void processBatch_redeliveredOutOfWindowEvent_deduplicatedSoNotDoubleCounted() {
        batchStateManager.tryStartBatch("BATCH-OOW-DUP", 2);
        TransactionEvent outOfWindow = tx("TXN-OOW", "ACC-1", "100.00", LocalDateTime.of(2026, 12, 15, 7, 30, 0), Direction.OUT);

        processor.processBatch(List.of(outOfWindow, outOfWindow));

        // Redelivered out-of-window event counts seen=1 (still RUNNING, waiting for 2nd unique event)
        assertThat(batchStateManager.getSnapshot().status()).isEqualTo(BatchStatus.RUNNING);
        assertThat(batchStateManager.getSnapshot().totalSeenCount()).isEqualTo(1);
        assertThat(batchStateManager.getSnapshot().skippedCount()).isEqualTo(2);
    }

    @Test
    void constructor_invalidParameters_throwIllegalArgumentException() {
        RuleEngine engine = mock(RuleEngine.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                null, "09:00:00", 60, 100, 100, 2, 0L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                "09:00:00", "08:00:00", 60, 100, 100, 2, 0L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                "08:00:00", "09:00:00", 0, 100, 100, 2, 0L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                "08:00:00", "09:00:00", 60, 100, 100, -1, 0L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                "08:00:00", "09:00:00", 60, 100, 100, 2, -1L
        )).isInstanceOf(IllegalArgumentException.class);
        // Integer.MAX_VALUE would overflow (maxDbInsertRetries + 1) -> must fail fast in constructor
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                "08:00:00", "09:00:00", 60, 100, 100, Integer.MAX_VALUE, 0L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                "08:00:00", "09:00:00", 60, 100, 100, 101, 0L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, engine, alertEventBatchRepository,
                "08:00:00", "09:00:00", 60, 100, 100, 2, 60_001L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, null, new TransactionValidator("08:00:00", "09:00:00"),
                engine, alertEventBatchRepository, 2, 0L
        )).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new TransactionProcessor(
                batchStateManager, idempotencyStore, new com.cashflow.state.BoundedAccountStateStore(100, 60, 100),
                null, engine, alertEventBatchRepository, 2, 0L
        )).isInstanceOf(IllegalArgumentException.class);
    }

    private TransactionEvent tx(String id, String acc, String amount, LocalDateTime ts, Direction dir) {
        return new TransactionEvent(id, acc, new BigDecimal(amount), ts, "VND", dir);
    }

    private LimitConfig config(RuleCode code, String threshold) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(true)
                .updatedAt(LocalDateTime.now())
                .build();
    }
}
