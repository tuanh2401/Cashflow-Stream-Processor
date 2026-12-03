package com.cashflow.v2.rule;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.rule.impl.MuleAccountRule;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class MuleAccountRuleTest {

    private final MuleAccountRule rule = new MuleAccountRule();
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.MULE_ACCOUNT)
            .thresholdAmount(new BigDecimal("5000000000.00"))
            .ratioPercent(90)
            .enabled(true)
            .build();

    @Test
    void shouldAlertOnceWhenInAndOutMeetThresholdAndRatioAtLeast90Percent() {
        AccountState state = new AccountState();
        LocalDateTime ts = LocalDateTime.of(2026, 11, 30, 8, 30, 0);

        state.addIn(new BigDecimal("10000000000.00"));
        state.addOut(new BigDecimal("9000000000.00")); // Exactly 90%

        TransactionEvent txOut = new TransactionEvent("TX-1", "ACC-MULE", new BigDecimal("9000000000.00"), ts, "VND", Direction.OUT);
        Optional<AlertEvent> alert = rule.evaluate("BATCH-1", txOut, state, config);

        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.MULE_ACCOUNT);
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("9000000000.00");

        // Subsequent event must not alert again
        TransactionEvent txLater = new TransactionEvent("TX-2", "ACC-MULE", new BigDecimal("500000000.00"), ts.plusMinutes(1), "VND", Direction.OUT);
        assertThat(rule.evaluate("BATCH-1", txLater, state, config)).isEmpty();
    }

    @Test
    void shouldNotAlertWhenOutRatioIsBelow90Percent() {
        AccountState state = new AccountState();
        state.addIn(new BigDecimal("10000000000.00"));
        state.addOut(new BigDecimal("8999999999.00"));

        TransactionEvent txOut = new TransactionEvent(
                "TX-3", "ACC-1", new BigDecimal("8999999999.00"),
                LocalDateTime.of(2026, 11, 30, 8, 30, 0), "VND", Direction.OUT
        );

        assertThat(rule.evaluate("BATCH-1", txOut, state, config)).isEmpty();
    }

    @Test
    void shouldTriggerOnInEventWhenOutReachedThresholdFirst() {
        AccountState state = new AccountState();
        state.addOut(new BigDecimal("5000000000.00"));
        state.addIn(new BigDecimal("5000000000.00"));

        TransactionEvent txIn = new TransactionEvent(
                "TX-4", "ACC-2", new BigDecimal("5000000000.00"),
                LocalDateTime.of(2026, 11, 30, 8, 35, 0), "VND", Direction.IN
        );

        assertThat(rule.evaluate("BATCH-1", txIn, state, config)).isPresent();
    }
}
