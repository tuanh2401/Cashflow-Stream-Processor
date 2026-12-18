package com.cashflow.v3.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;

class SlidingWindowTrackerTest {

    private static final LocalDateTime BASE = LocalDateTime.of(2026, 12, 15, 8, 10, 0);

    @Test
    void recordAndGetSum_inOrderEventsWithin60s_accumulatesCorrectly() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 1000);

        assertThat(tracker.recordAndGetSum(BASE, new BigDecimal("300000000.00")))
                .isEqualByComparingTo("300000000.00");
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(20), new BigDecimal("300000000.00")))
                .isEqualByComparingTo("600000000.00");
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(60), new BigDecimal("250000000.00")))
                .isEqualByComparingTo("850000000.00");
        assertThat(tracker.size()).isEqualTo(3);
    }

    @Test
    void recordAndGetSum_exactBoundary60sKeptAnd61sEvicted() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 1000);

        tracker.recordAndGetSum(BASE, new BigDecimal("500000000.00"));
        // Exactly 60s later: BASE is NOT before (BASE+60s - 60s) => kept
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(60), new BigDecimal("400000000.00")))
                .isEqualByComparingTo("900000000.00");

        // 61s later: cutoff is BASE+1s => BASE is evicted
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(61), new BigDecimal("100000000.00")))
                .isEqualByComparingTo("500000000.00");
        assertThat(tracker.size()).isEqualTo(2);
    }

    @Test
    void recordAndGetSum_outOfOrderEvents_evictsOldestByEventTimestampNotArrivalOrder() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 1000);

        // t+40s arrives BEFORE t+20s
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(40), new BigDecimal("400000000.00")))
                .isEqualByComparingTo("400000000.00");
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(20), new BigDecimal("300000000.00")))
                .isEqualByComparingTo("700000000.00");
        assertThat(tracker.getWatermark()).isEqualTo(BASE.plusSeconds(40));

        // t+85s arrives => cutoff is t+25s => t+20s MUST be evicted even though it arrived after t+40s
        assertThat(tracker.recordAndGetSum(BASE.plusSeconds(85), new BigDecimal("200000000.00")))
                .isEqualByComparingTo("600000000.00");
        assertThat(tracker.size()).isEqualTo(2);
    }

    @Test
    void recordAndGetSum_veryLateEventOutsideWindow_isDroppedCleanly() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 1000);

        tracker.recordAndGetSum(BASE.plusSeconds(120), new BigDecimal("500000000.00"));
        // t+59s is before cutoff (t+60s) => must be ignored cleanly
        BigDecimal sum = tracker.recordAndGetSum(BASE.plusSeconds(59), new BigDecimal("999000000.00"));

        assertThat(sum).isEqualByComparingTo("500000000.00");
        assertThat(tracker.size()).isEqualTo(1);
    }

    @Test
    void recordAndGetSum_exceedingMaxEntries_evictsOldestAndBoundsMemory() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 3);

        tracker.recordAndGetSum(BASE.plusSeconds(10), new BigDecimal("100.00"));
        tracker.recordAndGetSum(BASE.plusSeconds(20), new BigDecimal("200.00"));
        tracker.recordAndGetSum(BASE.plusSeconds(30), new BigDecimal("300.00"));
        BigDecimal sum = tracker.recordAndGetSum(BASE.plusSeconds(40), new BigDecimal("400.00"));

        assertThat(tracker.size()).isEqualTo(3);
        assertThat(sum).isEqualByComparingTo("900.00");
    }

    @Test
    void recordAndGetSum_invalidInputs_throwIllegalArgumentException() {
        SlidingWindowTracker tracker = new SlidingWindowTracker(60, 100);

        assertThatThrownBy(() -> tracker.recordAndGetSum(null, new BigDecimal("100.00")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> tracker.recordAndGetSum(BASE, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> tracker.recordAndGetSum(BASE, BigDecimal.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> tracker.recordAndGetSum(BASE, new BigDecimal("-1.00")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructor_nonPositiveParameters_throwIllegalArgumentException() {
        assertThatThrownBy(() -> new SlidingWindowTracker(0, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SlidingWindowTracker(60, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
