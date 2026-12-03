package com.cashflow.v2.service;

import com.cashflow.v2.config.RuleConfigCache;
import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.messaging.TransactionKafkaProducer;
import com.cashflow.v2.repository.AlertEventRepository;
import com.cashflow.v2.repository.AuditLogRepository;
import com.cashflow.v2.repository.LimitConfigRepository;
import com.cashflow.v2.rule.RuleEngine;
import com.cashflow.v2.rule.impl.CumulativeLimitRule;
import com.cashflow.v2.rule.impl.MuleAccountRule;
import com.cashflow.v2.rule.impl.SingleLimitRule;
import com.cashflow.v2.rule.impl.SlidingLimitRule;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class MockTransactionGeneratorTest {

    @Mock
    private TransactionKafkaProducer producer;
    @Mock
    private LimitConfigRepository limitConfigRepository;
    @Mock
    private AlertEventRepository alertEventRepository;
    @Mock
    private AuditLogRepository auditLogRepository;

    @Test
    void shouldStreamExpectedCountWithinTimeWindowAndDetectAll4PlantedRules() {
        List<TransactionEvent> published = new ArrayList<>();
        doAnswer(inv -> {
            published.add(inv.getArgument(0));
            return null;
        }).when(producer).send(any(TransactionEvent.class));

        List<AlertEvent> savedAlerts = new ArrayList<>();
        doAnswer(inv -> {
            savedAlerts.addAll(inv.getArgument(0));
            return inv.getArgument(0);
        }).when(alertEventRepository).saveAll(anyList());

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
        BatchStateManager stateManager = new BatchStateManager(10_000);
        TransactionProcessor processor = new TransactionProcessor(
                stateManager, ruleEngine, alertEventRepository, auditLogRepository,
                "08:00:00", "09:00:00", 100
        );
        MockTransactionGenerator generator = new MockTransactionGenerator(producer, stateManager, processor);

        stateManager.resetForNewBatch("BATCH-GEN", 100);
        long sent = generator.generateAndPublish("BATCH-GEN", 100);

        assertThat(sent).isEqualTo(100);
        assertThat(published).hasSize(100);
        verify(producer).flush();

        LocalTime start = LocalTime.of(8, 0, 0);
        LocalTime end = LocalTime.of(9, 0, 0);
        assertThat(published).allSatisfy(tx -> {
            LocalTime t = tx.timestamp().toLocalTime();
            assertThat(!t.isBefore(start) && !t.isAfter(end)).isTrue();
            assertThat(tx.currency()).isEqualTo("VND");
        });

        // Feed generated stream into TransactionProcessor and verify all 4 AML rules fire
        processor.processBatch(published);

        assertThat(stateManager.getProcessedCount()).isEqualTo(100);
        assertThat(stateManager.getStatus()).isEqualTo("SUCCESS");
        assertThat(savedAlerts)
                .extracting(AlertEvent::getRuleCode)
                .contains(
                        RuleCode.SINGLE_LIMIT,
                        RuleCode.SLIDING_LIMIT,
                        RuleCode.CUMULATIVE_LIMIT,
                        RuleCode.MULE_ACCOUNT
                );
    }
}
