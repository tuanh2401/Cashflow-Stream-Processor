package com.cashflow.v2.rule;

import com.cashflow.v2.config.RuleConfigCache;
import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.repository.LimitConfigRepository;
import com.cashflow.v2.rule.impl.CumulativeLimitRule;
import com.cashflow.v2.rule.impl.MuleAccountRule;
import com.cashflow.v2.rule.impl.SingleLimitRule;
import com.cashflow.v2.rule.impl.SlidingLimitRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(MockitoExtension.class)
class RuleEngineTest {

    @Mock
    private LimitConfigRepository limitConfigRepository;

    private RuleConfigCache cache;
    private RuleEngine ruleEngine;

    @BeforeEach
    void setUp() {
        cache = new RuleConfigCache(limitConfigRepository);
        cache.putForTest(LimitConfig.builder()
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .thresholdAmount(new BigDecimal("1000000000.00"))
                .enabled(true)
                .build());
        cache.putForTest(LimitConfig.builder()
                .ruleCode(RuleCode.SLIDING_LIMIT)
                .thresholdAmount(new BigDecimal("800000000.00"))
                .windowSeconds(60)
                .enabled(false) // Disabled rule should be skipped
                .build());
        cache.putForTest(LimitConfig.builder()
                .ruleCode(RuleCode.CUMULATIVE_LIMIT)
                .thresholdAmount(new BigDecimal("5000000000.00"))
                .enabled(true)
                .build());
        cache.putForTest(LimitConfig.builder()
                .ruleCode(RuleCode.MULE_ACCOUNT)
                .thresholdAmount(new BigDecimal("5000000000.00"))
                .ratioPercent(90)
                .enabled(true)
                .build());

        ruleEngine = new RuleEngine(
                List.of(new SingleLimitRule(), new SlidingLimitRule(), new CumulativeLimitRule(), new MuleAccountRule()),
                cache
        );
    }

    @Test
    void shouldEvaluateEnabledRulesAndSkipDisabledRules() {
        AccountState state = new AccountState();
        BigDecimal amount = new BigDecimal("6000000000.00");
        state.addIn(amount);
        state.addOut(amount);

        TransactionEvent event = new TransactionEvent(
                "TX-1", "ACC-1", amount,
                LocalDateTime.of(2026, 11, 30, 8, 45, 0), "VND", Direction.OUT
        );

        List<AlertEvent> alerts = ruleEngine.evaluateAll("BATCH-1", event, state);

        assertThat(alerts)
                .extracting(AlertEvent::getRuleCode)
                .containsExactlyInAnyOrder(RuleCode.SINGLE_LIMIT, RuleCode.CUMULATIVE_LIMIT, RuleCode.MULE_ACCOUNT)
                .doesNotContain(RuleCode.SLIDING_LIMIT);
    }
}
