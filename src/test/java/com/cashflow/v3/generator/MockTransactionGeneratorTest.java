package com.cashflow.v3.generator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.cashflow.v3.config.RuleConfigCache;
import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.processor.BatchStateManager;
import com.cashflow.v3.processor.BatchStatus;
import com.cashflow.v3.processor.TransactionProcessor;
import com.cashflow.v3.repository.AlertEventBatchRepository;
import com.cashflow.v3.repository.AuditLogRepository;
import com.cashflow.v3.repository.LimitConfigRepository;
import com.cashflow.v3.rule.CumulativeLimitRule;
import com.cashflow.v3.rule.MuleAccountRule;
import com.cashflow.v3.rule.RuleEngine;
import com.cashflow.v3.rule.SingleLimitRule;
import com.cashflow.v3.rule.SlidingLimitRule;
import com.cashflow.v3.state.BoundedIdempotencyStore;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class MockTransactionGeneratorTest {

    private static final LocalTime START = LocalTime.of(8, 0, 0);
    private static final LocalTime END = LocalTime.of(9, 0, 0);

    private final MockTransactionGenerator generator = new MockTransactionGenerator();

    @Test
    void generateAndStream_exactCountUniqueIdsAndAllWithin0800To0900() {
        Set<String> ids = new HashSet<>();
        AtomicLong count = new AtomicLong(0);

        long generated = generator.generateAndStream(250, "B1", event -> {
            count.incrementAndGet();
            assertThat(event).isNotNull();
            assertThat(event.transactionId()).isNotBlank();
            assertThat(event.accountId()).isNotBlank();
            assertThat(event.amount()).isGreaterThan(BigDecimal.ZERO);
            assertThat(event.currency()).isEqualTo("VND");
            assertThat(event.direction()).isNotNull();
            LocalTime t = event.timestamp().toLocalTime();
            assertThat(t).isBetween(START, END);
            assertThat(ids.add(event.transactionId())).isTrue();
        });

        assertThat(generated).isEqualTo(250);
        assertThat(count.get()).isEqualTo(250);
    }

    @Test
    void generateAndStream_smallCountBelowSeededTotal_respectsExactRequestedTotal() {
        List<TransactionEvent> events = new ArrayList<>();
        long generated = generator.generateAndStream(5, "SMALL", events::add);

        assertThat(generated).isEqualTo(5);
        assertThat(events).hasSize(5);
    }

    @Test
    void generateAndStream_seededSampleViolations_triggerAllFourAmlRulesThroughProcessor() {
        LimitConfigRepository limitRepo = mock(LimitConfigRepository.class);
        when(limitRepo.findAll()).thenReturn(List.of(
                cfg(RuleCode.SINGLE_LIMIT, "1000000000.00"),
                cfg(RuleCode.SLIDING_LIMIT, "800000000.00"),
                cfg(RuleCode.CUMULATIVE_LIMIT, "5000000000.00"),
                cfg(RuleCode.MULE_ACCOUNT, "5000000000.00")
        ));
        RuleConfigCache cache = new RuleConfigCache(limitRepo);
        cache.reload();

        List<AlertEvent> alerts = new ArrayList<>();
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> {
            @SuppressWarnings("unchecked")
            List<AlertEvent> batch = inv.getArgument(0);
            alerts.addAll(batch);
            return batch.size();
        });

        BatchStateManager manager = new BatchStateManager(mock(AuditLogRepository.class));
        TransactionProcessor processor = new TransactionProcessor(
                manager,
                new BoundedIdempotencyStore(10_000),
                new RuleEngine(List.of(new SingleLimitRule(), new SlidingLimitRule(),
                        new CumulativeLimitRule(), new MuleAccountRule()), cache),
                alertRepo,
                "08:00:00",
                "09:00:00",
                60,
                10_000,
                1_000
        );

        int total = 200;
        manager.tryStartBatch("BATCH-GEN", total, processor::resetState);
        List<TransactionEvent> chunk = new ArrayList<>(50);
        generator.generateAndStream(total, "GEN1", event -> {
            chunk.add(event);
            if (chunk.size() == 50) {
                processor.processBatch(List.copyOf(chunk));
                chunk.clear();
            }
        });
        if (!chunk.isEmpty()) {
            processor.processBatch(List.copyOf(chunk));
        }

        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(manager.getSnapshot().processedCount()).isEqualTo(total);
        assertThat(alerts).extracting(AlertEvent::getRuleCode).contains(
                RuleCode.SINGLE_LIMIT,
                RuleCode.SLIDING_LIMIT,
                RuleCode.CUMULATIVE_LIMIT,
                RuleCode.MULE_ACCOUNT
        );
    }

    @Test
    void generateAndStream_invalidArguments_throwIllegalArgumentException() {
        assertThatThrownBy(() -> generator.generateAndStream(0, "B1", e -> {}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> generator.generateAndStream(-5, "B1", e -> {}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> generator.generateAndStream(10, "  ", e -> {}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> generator.generateAndStream(10, "B1", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private LimitConfig cfg(RuleCode code, String threshold) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(true)
                .updatedAt(LocalDateTime.now())
                .build();
    }
}
