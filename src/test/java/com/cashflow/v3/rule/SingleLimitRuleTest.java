package com.cashflow.v3.rule;

import static org.assertj.core.api.Assertions.assertThat;

import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.state.AccountState;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class SingleLimitRuleTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 5, 0);
    private final SingleLimitRule rule = new SingleLimitRule();
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.SINGLE_LIMIT)
            .thresholdAmount(new BigDecimal("1000000000.00"))
            .enabled(true)
            .updatedAt(T0)
            .build();

    @Test
    void evaluate_outAmountStrictlyGreaterThanThreshold_triggersAlert() {
        TransactionEvent tx = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1000000000.01"), T0, "VND", Direction.OUT);
        AccountState state = new AccountState("ACC-1", 60, 1000);

        Optional<AlertEvent> alert = rule.evaluate(tx, state, config);

        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.SINGLE_LIMIT);
        assertThat(alert.get().getTransactionId()).isEqualTo("TXN-1");
        assertThat(alert.get().getAccountId()).isEqualTo("ACC-1");
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("1000000000.01");
        assertThat(alert.get().getThresholdAmount()).isEqualByComparingTo("1000000000.00");
        assertThat(alert.get().getStatus()).isEqualTo("OPEN");
        assertThat(alert.get().getEventTimestamp()).isEqualTo(T0);
        assertThat(alert.get().getCreatedAt()).isNotNull();
    }

    @Test
    void evaluate_outAmountEqualToOrLessThanThreshold_doesNotTrigger() {
        AccountState state = new AccountState("ACC-1", 60, 1000);
        TransactionEvent exactBoundary = new TransactionEvent("TXN-EQ", "ACC-1", new BigDecimal("1000000000.00"), T0, "VND", Direction.OUT);
        TransactionEvent below = new TransactionEvent("TXN-LT", "ACC-1", new BigDecimal("999999999.99"), T0, "VND", Direction.OUT);

        assertThat(rule.evaluate(exactBoundary, state, config)).isEmpty();
        assertThat(rule.evaluate(below, state, config)).isEmpty();
    }

    @Test
    void evaluate_inDirectionAboveThreshold_doesNotTrigger() {
        AccountState state = new AccountState("ACC-1", 60, 1000);
        TransactionEvent inTx = new TransactionEvent("TXN-IN", "ACC-1", new BigDecimal("5000000000.00"), T0, "VND", Direction.IN);

        assertThat(rule.evaluate(inTx, state, config)).isEmpty();
    }

    @Test
    void evaluate_multipleQualifyingOutTransactions_triggersEveryTime() {
        AccountState state = new AccountState("ACC-1", 60, 1000);
        TransactionEvent tx1 = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1500000000.00"), T0, "VND", Direction.OUT);
        TransactionEvent tx2 = new TransactionEvent("TXN-2", "ACC-1", new BigDecimal("2000000000.00"), T0.plusSeconds(10), "VND", Direction.OUT);

        assertThat(rule.evaluate(tx1, state, config)).isPresent();
        assertThat(rule.evaluate(tx2, state, config)).isPresent();
    }

    @Test
    void evaluate_disabledConfig_doesNotTrigger() {
        AccountState state = new AccountState("ACC-1", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-DIS", "ACC-1", new BigDecimal("5000000000.00"), T0, "VND", Direction.OUT);
        LimitConfig disabled = LimitConfig.builder()
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .thresholdAmount(new BigDecimal("1000000000.00"))
                .enabled(false)
                .updatedAt(T0)
                .build();

        assertThat(rule.evaluate(tx, state, disabled)).isEmpty();
    }

    @Test
    void evaluate_nullInputs_returnsEmptySafely() {
        AccountState state = new AccountState("ACC-1", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1500000000.00"), T0, "VND", Direction.OUT);

        assertThat(rule.evaluate(null, state, config)).isEmpty();
        assertThat(rule.evaluate(tx, state, null)).isEmpty();
    }
}
