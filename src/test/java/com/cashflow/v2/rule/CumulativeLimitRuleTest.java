package com.cashflow.v2.rule;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.rule.impl.CumulativeLimitRule;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class CumulativeLimitRuleTest {

    private final CumulativeLimitRule rule = new CumulativeLimitRule();
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.CUMULATIVE_LIMIT)
            .thresholdAmount(new BigDecimal("5000000000.00"))
            .enabled(true)
            .build();

    @Test
    void shouldAlertOnceWhenCumulativeOutExceedsThreshold() {
        AccountState state = new AccountState();
        LocalDateTime ts = LocalDateTime.of(2026, 11, 30, 8, 20, 0);

        state.addOut(new BigDecimal("5000000000.00"));
        TransactionEvent txAtThreshold = new TransactionEvent("TX-1", "ACC-1", new BigDecimal("1000000000.00"), ts, "VND", Direction.OUT);
        assertThat(rule.evaluate("BATCH-1", txAtThreshold, state, config)).isEmpty();

        state.addOut(new BigDecimal("1.00"));
        TransactionEvent txExceeds = new TransactionEvent("TX-2", "ACC-1", new BigDecimal("1.00"), ts.plusMinutes(5), "VND", Direction.OUT);
        Optional<AlertEvent> alert = rule.evaluate("BATCH-1", txExceeds, state, config);

        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.CUMULATIVE_LIMIT);
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("5000000001.00");

        // Second breach must not alert again
        state.addOut(new BigDecimal("1000000000.00"));
        TransactionEvent txLater = new TransactionEvent("TX-3", "ACC-1", new BigDecimal("1000000000.00"), ts.plusMinutes(10), "VND", Direction.OUT);
        assertThat(rule.evaluate("BATCH-1", txLater, state, config)).isEmpty();
    }
}
