package com.cashflow.v2.rule;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.rule.impl.SlidingLimitRule;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class SlidingLimitRuleTest {

    private final SlidingLimitRule rule = new SlidingLimitRule();
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.SLIDING_LIMIT)
            .thresholdAmount(new BigDecimal("800000000.00"))
            .windowSeconds(60)
            .enabled(true)
            .build();

    @Test
    void shouldAlertOnceWhenOutSumWithin60sExceedsThreshold() {
        AccountState state = new AccountState();
        LocalDateTime base = LocalDateTime.of(2026, 11, 30, 8, 10, 0);

        TransactionEvent tx1 = new TransactionEvent("TX-1", "ACC-1", new BigDecimal("500000000.00"), base, "VND", Direction.OUT);
        TransactionEvent tx2 = new TransactionEvent("TX-2", "ACC-1", new BigDecimal("350000000.00"), base.plusSeconds(30), "VND", Direction.OUT);
        TransactionEvent tx3 = new TransactionEvent("TX-3", "ACC-1", new BigDecimal("200000000.00"), base.plusSeconds(40), "VND", Direction.OUT);

        assertThat(rule.evaluate("BATCH-1", tx1, state, config)).isEmpty();

        Optional<AlertEvent> alert2 = rule.evaluate("BATCH-1", tx2, state, config);
        assertThat(alert2).isPresent();
        assertThat(alert2.get().getRuleCode()).isEqualTo(RuleCode.SLIDING_LIMIT);
        assertThat(alert2.get().getViolatedAmount()).isEqualByComparingTo("850000000.00");

        // Subsequent violation in the same shift must not alert again
        assertThat(rule.evaluate("BATCH-1", tx3, state, config)).isEmpty();
    }

    @Test
    void shouldEvictExpiredEntriesOutside60SecondWindow() {
        AccountState state = new AccountState();
        LocalDateTime base = LocalDateTime.of(2026, 11, 30, 8, 10, 0);

        TransactionEvent tx1 = new TransactionEvent("TX-1", "ACC-1", new BigDecimal("500000000.00"), base, "VND", Direction.OUT);
        TransactionEvent tx2 = new TransactionEvent("TX-2", "ACC-1", new BigDecimal("400000000.00"), base.plusSeconds(61), "VND", Direction.OUT);

        assertThat(rule.evaluate("BATCH-1", tx1, state, config)).isEmpty();
        assertThat(rule.evaluate("BATCH-1", tx2, state, config)).isEmpty();
        assertThat(state.getSlidingWindowSize()).isEqualTo(1);
        assertThat(state.getSlidingOutSum()).isEqualByComparingTo("400000000.00");
    }
}
