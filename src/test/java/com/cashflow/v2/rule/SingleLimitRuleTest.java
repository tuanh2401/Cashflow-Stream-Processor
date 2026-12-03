package com.cashflow.v2.rule;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.rule.impl.SingleLimitRule;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class SingleLimitRuleTest {

    private final SingleLimitRule rule = new SingleLimitRule();
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.SINGLE_LIMIT)
            .thresholdAmount(new BigDecimal("1000000000.00"))
            .enabled(true)
            .build();

    @Test
    void shouldAlertWhenOutAmountExceedsThreshold() {
        TransactionEvent event = new TransactionEvent(
                "TX-1", "ACC-1", new BigDecimal("1000000001.00"),
                LocalDateTime.of(2026, 11, 30, 8, 15, 0), "VND", Direction.OUT
        );

        Optional<AlertEvent> alert = rule.evaluate("BATCH-1", event, new AccountState(), config);

        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.SINGLE_LIMIT);
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("1000000001.00");
    }

    @Test
    void shouldNotAlertWhenOutAmountEqualsThreshold() {
        TransactionEvent event = new TransactionEvent(
                "TX-2", "ACC-1", new BigDecimal("1000000000.00"),
                LocalDateTime.of(2026, 11, 30, 8, 15, 0), "VND", Direction.OUT
        );

        Optional<AlertEvent> alert = rule.evaluate("BATCH-1", event, new AccountState(), config);

        assertThat(alert).isEmpty();
    }

    @Test
    void shouldIgnoreInTransactions() {
        TransactionEvent event = new TransactionEvent(
                "TX-3", "ACC-1", new BigDecimal("5000000000.00"),
                LocalDateTime.of(2026, 11, 30, 8, 15, 0), "VND", Direction.IN
        );

        Optional<AlertEvent> alert = rule.evaluate("BATCH-1", event, new AccountState(), config);

        assertThat(alert).isEmpty();
    }
}
