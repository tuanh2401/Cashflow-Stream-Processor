package com.cashflow.rule;

import static org.assertj.core.api.Assertions.assertThat;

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

class SlidingLimitRuleTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 10, 0);
    private final SlidingLimitRule rule = new SlidingLimitRule();
    private final LimitConfig config = LimitConfig.builder()
            .ruleCode(RuleCode.SLIDING_LIMIT)
            .thresholdAmount(new BigDecimal("800000000.00"))
            .enabled(true)
            .updatedAt(T0)
            .build();

    @Test
    void evaluate_sliding60sSumExceedsThreshold_triggersOncePerShiftOnly() {
        AccountState state = new AccountState("ACC-S1", 60, 1000);

        // Tx1: 300M (sum 300M <= 800M)
        TransactionEvent tx1 = new TransactionEvent("TXN-1", "ACC-S1", new BigDecimal("300000000.00"), T0, "VND", Direction.OUT);
        state.recordTransaction(tx1.direction(), tx1.amount(), tx1.timestamp());
        assertThat(rule.evaluate(tx1, state, config)).isEmpty();

        // Tx2: 500M at t+20s (sum exactly 800M == threshold => NOT triggered)
        TransactionEvent tx2 = new TransactionEvent("TXN-2", "ACC-S1", new BigDecimal("500000000.00"), T0.plusSeconds(20), "VND", Direction.OUT);
        state.recordTransaction(tx2.direction(), tx2.amount(), tx2.timestamp());
        assertThat(rule.evaluate(tx2, state, config)).isEmpty();

        // Tx3: 100M at t+30s (sum 900M > 800M => TRIGGERED)
        TransactionEvent tx3 = new TransactionEvent("TXN-3", "ACC-S1", new BigDecimal("100000000.00"), T0.plusSeconds(30), "VND", Direction.OUT);
        state.recordTransaction(tx3.direction(), tx3.amount(), tx3.timestamp());
        Optional<AlertEvent> alert = rule.evaluate(tx3, state, config);
        assertThat(alert).isPresent();
        assertThat(alert.get().getRuleCode()).isEqualTo(RuleCode.SLIDING_LIMIT);
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("900000000.00");

        // Tx4: another 300M at t+40s => already alerted in shift => NO duplicate alert
        TransactionEvent tx4 = new TransactionEvent("TXN-4", "ACC-S1", new BigDecimal("300000000.00"), T0.plusSeconds(40), "VND", Direction.OUT);
        state.recordTransaction(tx4.direction(), tx4.amount(), tx4.timestamp());
        assertThat(rule.evaluate(tx4, state, config)).isEmpty();
    }

    @Test
    void evaluate_transactionsSpacedOver60s_evictsOldAndDoesNotTrigger() {
        AccountState state = new AccountState("ACC-S2", 60, 1000);

        TransactionEvent tx1 = new TransactionEvent("TXN-1", "ACC-S2", new BigDecimal("500000000.00"), T0, "VND", Direction.OUT);
        state.recordTransaction(tx1.direction(), tx1.amount(), tx1.timestamp());
        assertThat(rule.evaluate(tx1, state, config)).isEmpty();

        // 61s later: tx1 expired, current sliding sum = 500M <= 800M
        TransactionEvent tx2 = new TransactionEvent("TXN-2", "ACC-S2", new BigDecimal("500000000.00"), T0.plusSeconds(61), "VND", Direction.OUT);
        state.recordTransaction(tx2.direction(), tx2.amount(), tx2.timestamp());
        assertThat(rule.evaluate(tx2, state, config)).isEmpty();
    }

    @Test
    void evaluate_disabledConfig_doesNotTriggerAndDoesNotMarkState() {
        AccountState state = new AccountState("ACC-S4", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-DIS", "ACC-S4", new BigDecimal("900000000.00"), T0, "VND", Direction.OUT);
        state.recordTransaction(tx.direction(), tx.amount(), tx.timestamp());
        LimitConfig disabled = LimitConfig.builder()
                .ruleCode(RuleCode.SLIDING_LIMIT)
                .thresholdAmount(new BigDecimal("800000000.00"))
                .enabled(false)
                .updatedAt(T0)
                .build();

        assertThat(rule.evaluate(tx, state, disabled)).isEmpty();
        assertThat(state.hasTriggered(RuleCode.SLIDING_LIMIT)).isFalse();
    }

    @Test
    void evaluate_inDirectionOrNullInputs_doesNotTrigger() {
        AccountState state = new AccountState("ACC-S3", 60, 1000);
        state.recordTransaction(Direction.OUT, new BigDecimal("900000000.00"), T0);
        TransactionEvent inTx = new TransactionEvent("TXN-IN", "ACC-S3", new BigDecimal("100000000.00"), T0.plusSeconds(5), "VND", Direction.IN);

        assertThat(rule.evaluate(inTx, state, config)).isEmpty();
        assertThat(rule.evaluate(null, state, config)).isEmpty();
        assertThat(rule.evaluate(inTx, null, config)).isEmpty();
        assertThat(rule.evaluate(inTx, state, null)).isEmpty();
    }

    @Test
    void evaluate_customSlidingWindowSeconds_descriptionReflectsActualWindowInsteadOfHardcoded60s() {
        AccountState state = new AccountState("ACC-S5", 120, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-120", "ACC-S5", new BigDecimal("900000000.00"), T0, "VND", Direction.OUT);
        state.recordTransaction(tx.direction(), tx.amount(), tx.timestamp());

        Optional<AlertEvent> alert = rule.evaluate(tx, state, config);
        assertThat(alert).isPresent();
        assertThat(alert.get().getDescription())
                .startsWith("Rolling 120s OUT sum")
                .doesNotContain("60s");
    }
}
