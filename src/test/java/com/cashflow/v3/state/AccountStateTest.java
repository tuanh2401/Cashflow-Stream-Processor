package com.cashflow.v3.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.RuleCode;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;

class AccountStateTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 0, 0);

    @Test
    void recordTransaction_inAndOutDirections_updatesSeparateTotalsAndSlidingOutOnly() {
        AccountState state = new AccountState("ACC-001", 60, 1000);

        state.recordTransaction(Direction.IN, new BigDecimal("5000000000.00"), T0);
        state.recordTransaction(Direction.OUT, new BigDecimal("300000000.00"), T0.plusSeconds(10));
        state.recordTransaction(Direction.OUT, new BigDecimal("600000000.00"), T0.plusSeconds(20));

        assertThat(state.getAccountId()).isEqualTo("ACC-001");
        assertThat(state.getCumulativeIn()).isEqualByComparingTo("5000000000.00");
        assertThat(state.getCumulativeOut()).isEqualByComparingTo("900000000.00");
        // IN transaction must NOT be counted in sliding OUT window
        assertThat(state.getCurrentSlidingOutSum()).isEqualByComparingTo("900000000.00");
    }

    @Test
    void recordTransaction_veryLateOutEvent_stillCountsInCumulativeOutButDroppedFromSlidingWindow() {
        AccountState state = new AccountState("ACC-002", 60, 1000);

        state.recordTransaction(Direction.OUT, new BigDecimal("500000000.00"), T0.plusSeconds(120));
        // Late event within shift (08:00:10) but older than 60s window from watermark 08:02:00
        state.recordTransaction(Direction.OUT, new BigDecimal("400000000.00"), T0.plusSeconds(10));

        assertThat(state.getCumulativeOut()).isEqualByComparingTo("900000000.00");
        assertThat(state.getCurrentSlidingOutSum()).isEqualByComparingTo("500000000.00");
    }

    @Test
    void markTriggered_tracksOncePerShiftFlagsIdempotently() {
        AccountState state = new AccountState("ACC-003", 60, 1000);

        assertThat(state.hasTriggered(RuleCode.SLIDING_LIMIT)).isFalse();
        assertThat(state.markTriggered(RuleCode.SLIDING_LIMIT)).isTrue();
        assertThat(state.hasTriggered(RuleCode.SLIDING_LIMIT)).isTrue();
        assertThat(state.markTriggered(RuleCode.SLIDING_LIMIT)).isFalse();
        assertThat(state.hasTriggered(RuleCode.CUMULATIVE_LIMIT)).isFalse();
    }

    @Test
    void recordTransaction_invalidInputs_throwIllegalArgumentException() {
        AccountState state = new AccountState("ACC-004", 60, 1000);

        assertThatThrownBy(() -> state.recordTransaction(null, new BigDecimal("100.00"), T0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> state.recordTransaction(Direction.OUT, null, T0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> state.recordTransaction(Direction.OUT, BigDecimal.ZERO, T0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> state.recordTransaction(Direction.OUT, new BigDecimal("100.00"), null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> state.markTriggered(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructor_blankAccountId_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new AccountState("  ", 60, 1000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountState(null, 60, 1000))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
