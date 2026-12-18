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

class CumulativeLimitRuleTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 15, 0);
    private final CumulativeLimitRule rule = new CumulativeLimitRule();
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.CUMULATIVE_LIMIT)
            .thresholdAmount(new BigDecimal("5000000000.00"))
            .enabled(true)
            .updatedAt(T0)
            .build();

    @Test
    void evaluate_cumulativeOutExceedsThreshold_triggersOncePerShiftOnly() {
        AccountState state = new AccountState("ACC-C1", 60, 1000);

        // Exactly 5B => NOT triggered (rule is strictly > 5B)
        for (int i = 0; i < 10; i++) {
            TransactionEvent tx = new TransactionEvent("TXN-" + i, "ACC-C1", new BigDecimal("500000000.00"), T0.plusMinutes(i * 2L), "VND", Direction.OUT);
            state.recordTransaction(tx.direction(), tx.amount(), tx.timestamp());
            assertThat(rule.evaluate(tx, state, config)).isEmpty();
        }

        // Next 0.01 VND pushes cumulativeOut to 5,000,000,000.01 => TRIGGERED
        TransactionEvent triggerTx = new TransactionEvent("TXN-TRIGGER", "ACC-C1", new BigDecimal("0.01"), T0.plusMinutes(25), "VND", Direction.OUT);
        state.recordTransaction(triggerTx.direction(), triggerTx.amount(), triggerTx.timestamp());
        Optional<AlertEvent> alert = rule.evaluate(triggerTx, state, config);
        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.CUMULATIVE_LIMIT);
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("5000000000.01");

        // Subsequent OUT tx => already alerted in shift => NO duplicate
        TransactionEvent nextTx = new TransactionEvent("TXN-NEXT", "ACC-C1", new BigDecimal("100000000.00"), T0.plusMinutes(30), "VND", Direction.OUT);
        state.recordTransaction(nextTx.direction(), nextTx.amount(), nextTx.timestamp());
        assertThat(rule.evaluate(nextTx, state, config)).isEmpty();
    }

    @Test
    void evaluate_disabledConfig_doesNotTriggerAndDoesNotMarkState() {
        AccountState state = new AccountState("ACC-C3", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-DIS", "ACC-C3", new BigDecimal("6000000000.00"), T0, "VND", Direction.OUT);
        state.recordTransaction(tx.direction(), tx.amount(), tx.timestamp());
        LimitConfig disabled = LimitConfig.builder()
                .ruleCode(RuleCode.CUMULATIVE_LIMIT)
                .thresholdAmount(new BigDecimal("5000000000.00"))
                .enabled(false)
                .updatedAt(T0)
                .build();

        assertThat(rule.evaluate(tx, state, disabled)).isEmpty();
        assertThat(state.hasTriggered(RuleCode.CUMULATIVE_LIMIT)).isFalse();
    }

    @Test
    void evaluate_inDirectionOrNullInputs_doesNotTrigger() {
        AccountState state = new AccountState("ACC-C2", 60, 1000);
        state.recordTransaction(Direction.OUT, new BigDecimal("6000000000.00"), T0);
        TransactionEvent inTx = new TransactionEvent("TXN-IN", "ACC-C2", new BigDecimal("100000000.00"), T0.plusMinutes(2), "VND", Direction.IN);

        assertThat(rule.evaluate(inTx, state, config)).isEmpty();
        assertThat(rule.evaluate(null, state, config)).isEmpty();
        assertThat(rule.evaluate(inTx, null, config)).isEmpty();
        assertThat(rule.evaluate(inTx, state, null)).isEmpty();
    }
}
