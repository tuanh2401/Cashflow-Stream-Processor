package com.cashflow.v2.service;

import com.cashflow.v2.config.RuleConfigCache;
import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.AuditLog;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.repository.AlertEventRepository;
import com.cashflow.v2.repository.AuditLogRepository;
import com.cashflow.v2.repository.LimitConfigRepository;
import com.cashflow.v2.rule.RuleEngine;
import com.cashflow.v2.rule.impl.CumulativeLimitRule;
import com.cashflow.v2.rule.impl.MuleAccountRule;
import com.cashflow.v2.rule.impl.SingleLimitRule;
import com.cashflow.v2.rule.impl.SlidingLimitRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class TransactionProcessorTest {

    @Mock
    private LimitConfigRepository limitConfigRepository;
    @Mock
    private AlertEventRepository alertEventRepository;
    @Mock
    private AuditLogRepository auditLogRepository;

    private BatchStateManager batchStateManager;
    private TransactionProcessor processor;

    @BeforeEach
    void setUp() {
        RuleConfigCache cache = new RuleConfigCache(limitConfigRepository);
        cache.putForTest(LimitConfig.builder().ruleCode(RuleCode.SINGLE_LIMIT)
                .thresholdAmount(new BigDecimal("1000000000.00")).enabled(true).build());
        cache.putForTest(LimitConfig.builder().ruleCode(RuleCode.SLIDING_LIMIT)
                .thresholdAmount(new BigDecimal("800000000.00")).windowSeconds(60).enabled(true).build());
        cache.putForTest(LimitConfig.builder().ruleCode(RuleCode.CUMULATIVE_LIMIT)
                .thresholdAmount(new BigDecimal("5000000000.00")).enabled(true).build());
        cache.putForTest(LimitConfig.builder().ruleCode(RuleCode.MULE_ACCOUNT)
                .thresholdAmount(new BigDecimal("5000000000.00")).ratioPercent(90).enabled(true).build());

        RuleEngine ruleEngine = new RuleEngine(
                List.of(new SingleLimitRule(), new SlidingLimitRule(), new CumulativeLimitRule(), new MuleAccountRule()),
                cache
        );
        batchStateManager = new BatchStateManager(10_000);
        processor = new TransactionProcessor(
                batchStateManager, ruleEngine, alertEventRepository, auditLogRepository,
                "08:00:00", "09:00:00", 100
        );
    }

    @Test
    void shouldSkipOutOfWindowAndAcceptExactBoundaries() {
        batchStateManager.resetForNewBatch("BATCH-WINDOW", 4);

        List<TransactionEvent> events = List.of(
                new TransactionEvent("TX-BEFORE", "ACC-1", new BigDecimal("2000000000.00"),
                        LocalDateTime.of(2026, 11, 30, 7, 59, 59), "VND", Direction.OUT),
                new TransactionEvent("TX-START", "ACC-1", new BigDecimal("100000000.00"),
                        LocalDateTime.of(2026, 11, 30, 8, 0, 0), "VND", Direction.OUT),
                new TransactionEvent("TX-END", "ACC-1", new BigDecimal("100000000.00"),
                        LocalDateTime.of(2026, 11, 30, 9, 0, 0), "VND", Direction.OUT),
                new TransactionEvent("TX-AFTER", "ACC-1", new BigDecimal("2000000000.00"),
                        LocalDateTime.of(2026, 11, 30, 9, 0, 1), "VND", Direction.OUT)
        );

        processor.processBatch(events);

        assertThat(batchStateManager.getProcessedCount()).isEqualTo(2);
        assertThat(batchStateManager.getSkippedOutOfWindowCount()).isEqualTo(2);
        assertThat(batchStateManager.getAlertCount()).isZero();
        assertThat(batchStateManager.getOrCreateAccountState("ACC-1").getTotalOut())
                .isEqualByComparingTo("200000000.00");
    }

    @Test
    void shouldIgnoreDuplicateTransactionIdWithoutDoubleCountingOrDuplicateAlert() {
        batchStateManager.resetForNewBatch("BATCH-DUP", 2);

        TransactionEvent tx = new TransactionEvent(
                "TX-DUP-1", "ACC-DUP", new BigDecimal("1500000000.00"),
                LocalDateTime.of(2026, 11, 30, 8, 30, 0), "VND", Direction.OUT
        );

        processor.processBatch(List.of(tx, tx));

        assertThat(batchStateManager.getProcessedCount()).isEqualTo(1);
        assertThat(batchStateManager.getDuplicateCount()).isEqualTo(1);
        assertThat(batchStateManager.getOrCreateAccountState("ACC-DUP").getTotalOut())
                .isEqualByComparingTo("1500000000.00");

        // SINGLE_LIMIT + SLIDING_LIMIT = 2 alerts from the single unique transaction
        assertThat(batchStateManager.getAlertCount()).isEqualTo(2);
    }

    @Test
    void shouldFinalizeBatchAndRepeatAccuratelyAcrossMultipleBatches() {
        TransactionEvent tx = new TransactionEvent(
                "TX-REPEAT", "ACC-R", new BigDecimal("1200000000.00"),
                LocalDateTime.of(2026, 11, 30, 8, 15, 0), "VND", Direction.OUT
        );

        // Batch 1
        batchStateManager.resetForNewBatch("BATCH-1", 1);
        batchStateManager.markProducerCompleted(1);
        processor.processBatch(List.of(tx));

        assertThat(batchStateManager.getStatus()).isEqualTo("SUCCESS");
        assertThat(batchStateManager.getProcessedCount()).isEqualTo(1);

        // Batch 2 with identical txId must produce identical results after reset
        batchStateManager.resetForNewBatch("BATCH-2", 1);
        batchStateManager.markProducerCompleted(1);
        processor.processBatch(List.of(tx));

        assertThat(batchStateManager.getStatus()).isEqualTo("SUCCESS");
        assertThat(batchStateManager.getProcessedCount()).isEqualTo(1);

        ArgumentCaptor<AuditLog> logCaptor = ArgumentCaptor.forClass(AuditLog.class);
        verify(auditLogRepository, times(2)).save(logCaptor.capture());
        assertThat(logCaptor.getAllValues())
                .extracting(AuditLog::getBatchName, AuditLog::getTotalProcessed, AuditLog::getStatus)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("BATCH-1", 1L, "SUCCESS"),
                        org.assertj.core.groups.Tuple.tuple("BATCH-2", 1L, "SUCCESS")
                );
        verify(alertEventRepository, times(2)).saveAll(anyList());
    }
}
