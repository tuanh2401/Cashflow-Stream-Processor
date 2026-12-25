package com.cashflow.rule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.Direction;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.state.AccountState;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class MuleAccountRuleTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 20, 0);
    private final MuleAccountRule rule = new MuleAccountRule(new BigDecimal("0.90"));
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.MULE_ACCOUNT)
            .thresholdAmount(new BigDecimal("5000000000.00"))
            .enabled(true)
            .updatedAt(T0)
            .build();

    @Test
    void evaluate_exactBoundaryIn5BOut5BAnd90PercentRatio_triggersOncePerShift() {
        AccountState state = new AccountState("ACC-M1", 60, 1000);
        // IN = 6,000,000,000; OUT = 5,400,000,000 => ratio exactly 90.00%
        state.recordTransaction(Direction.IN, new BigDecimal("6000000000.00"), T0);
        TransactionEvent outTx = new TransactionEvent("TXN-OUT", "ACC-M1", new BigDecimal("5400000000.00"), T0.plusMinutes(2), "VND", Direction.OUT);
        state.recordTransaction(outTx.direction(), outTx.amount(), outTx.timestamp());

        Optional<AlertEvent> alert = rule.evaluate(outTx, state, config);
        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.MULE_ACCOUNT);
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("5400000000.00");

        // Second qualifying tx must NOT alert again
        TransactionEvent outTx2 = new TransactionEvent("TXN-OUT2", "ACC-M1", new BigDecimal("100000000.00"), T0.plusMinutes(4), "VND", Direction.OUT);
        state.recordTransaction(outTx2.direction(), outTx2.amount(), outTx2.timestamp());
        assertThat(rule.evaluate(outTx2, state, config)).isEmpty();
    }

    @Test
    void evaluate_ratioJustBelow90Percent_doesNotTrigger() {
        AccountState state = new AccountState("ACC-M2", 60, 1000);
        // IN = 6,000,000,000; 90% = 5,400,000,000; OUT = 5,399,999,999.99 (89.9999999998%)
        state.recordTransaction(Direction.IN, new BigDecimal("6000000000.00"), T0);
        TransactionEvent outTx = new TransactionEvent("TXN-OUT", "ACC-M2", new BigDecimal("5399999999.99"), T0.plusMinutes(2), "VND", Direction.OUT);
        state.recordTransaction(outTx.direction(), outTx.amount(), outTx.timestamp());

        assertThat(rule.evaluate(outTx, state, config)).isEmpty();
    }

    @Test
    void evaluate_outBeforeIn_triggersWhenFinalInTransactionCompletesCondition() {
        AccountState state = new AccountState("ACC-M3", 60, 1000);
        // OUT arrives first (5B), IN arrives later (5.5B -> OUT/IN = 90.91% >= 90%, repeating decimal!)
        state.recordTransaction(Direction.OUT, new BigDecimal("5000000000.00"), T0);
        TransactionEvent inTx = new TransactionEvent("TXN-IN", "ACC-M3", new BigDecimal("5500000000.00"), T0.plusMinutes(2), "VND", Direction.IN);
        state.recordTransaction(inTx.direction(), inTx.amount(), inTx.timestamp());

        Optional<AlertEvent> alert = rule.evaluate(inTx, state, config);
        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.MULE_ACCOUNT);
    }

    @Test
    void evaluate_inOrOutBelow5BThreshold_doesNotTriggerEvenAt100PercentRatio() {
        AccountState state = new AccountState("ACC-M4", 60, 1000);
        state.recordTransaction(Direction.IN, new BigDecimal("4999999999.99"), T0);
        TransactionEvent outTx = new TransactionEvent("TXN-OUT", "ACC-M4", new BigDecimal("4999999999.99"), T0.plusMinutes(2), "VND", Direction.OUT);
        state.recordTransaction(outTx.direction(), outTx.amount(), outTx.timestamp());

        assertThat(rule.evaluate(outTx, state, config)).isEmpty();
    }

    @Test
    void evaluate_disabledConfig_doesNotTriggerAndDoesNotMarkState() {
        AccountState state = new AccountState("ACC-M6", 60, 1000);
        state.recordTransaction(Direction.IN, new BigDecimal("6000000000.00"), T0);
        TransactionEvent outTx = new TransactionEvent("TXN-DIS", "ACC-M6", new BigDecimal("5500000000.00"), T0.plusMinutes(1), "VND", Direction.OUT);
        state.recordTransaction(outTx.direction(), outTx.amount(), outTx.timestamp());
        LimitConfig disabled = LimitConfig.builder()
                .ruleCode(RuleCode.MULE_ACCOUNT)
                .thresholdAmount(new BigDecimal("5000000000.00"))
                .enabled(false)
                .updatedAt(T0)
                .build();

        assertThat(rule.evaluate(outTx, state, disabled)).isEmpty();
        assertThat(state.hasTriggered(RuleCode.MULE_ACCOUNT)).isFalse();
    }

    @Test
    void evaluate_nullInputs_returnsEmptySafely() {
        AccountState state = new AccountState("ACC-M5", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-1", "ACC-M5", new BigDecimal("5000000000.00"), T0, "VND", Direction.OUT);

        assertThat(rule.evaluate(null, state, config)).isEmpty();
        assertThat(rule.evaluate(tx, null, config)).isEmpty();
        assertThat(rule.evaluate(tx, state, null)).isEmpty();
    }

    @Test
    void evaluate_customRatioThreshold_usesConfiguredThresholdInsteadOfHardcoded90Percent() {
        MuleAccountRule relaxedRule = new MuleAccountRule(new BigDecimal("0.80"));
        AccountState state = new AccountState("ACC-M7", 60, 1000);
        // IN = 7B, OUT = 5.6B => ratio = 80.00% (passes 0.80, fails default 0.90)
        state.recordTransaction(Direction.IN, new BigDecimal("7000000000.00"), T0);
        TransactionEvent outTx = new TransactionEvent("TXN-80", "ACC-M7", new BigDecimal("5600000000.00"), T0.plusMinutes(2), "VND", Direction.OUT);
        state.recordTransaction(outTx.direction(), outTx.amount(), outTx.timestamp());

        assertThat(rule.evaluate(outTx, state, config)).isEmpty();
        Optional<AlertEvent> alert = relaxedRule.evaluate(outTx, state, config);
        assertThat(alert).isPresent();
        assertThat(alert.get().getDescription()).contains("80.00%");
    }

    @Test
    void constructor_invalidRatioThreshold_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new MuleAccountRule(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MuleAccountRule(BigDecimal.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MuleAccountRule(new BigDecimal("-0.10")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MuleAccountRule(new BigDecimal("1.01")))
                .isInstanceOf(IllegalArgumentException.class);
        // BigDecimal DoS bombs (extreme positive & negative exponents) must fail fast in O(1)
        assertThatThrownBy(() -> new MuleAccountRule(new BigDecimal("1E-100000000")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MuleAccountRule(new BigDecimal("1E+100000000")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
