package com.cashflow.v2.domain.state;

import lombok.Data;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * In-memory per-account state for AML rule evaluation within a single audit batch.
 * Designed for single-threaded access per Kafka partition (keyed by accountId).
 */
@Data
public class AccountState {

    public record SlidingEntry(long timestampMs, BigDecimal amount) {
    }

    private BigDecimal totalIn = BigDecimal.ZERO;
    private BigDecimal totalOut = BigDecimal.ZERO;
    private final Deque<SlidingEntry> slidingWindow = new ArrayDeque<>();
    private BigDecimal slidingOutSum = BigDecimal.ZERO;

    private boolean slidingAlerted;
    private boolean cumulativeAlerted;
    private boolean muleAlerted;

    public void addIn(BigDecimal amount) {
        totalIn = totalIn.add(amount);
    }

    public void addOut(BigDecimal amount) {
        totalOut = totalOut.add(amount);
    }

    /**
     * Appends an OUT transaction to the sliding window, evicts entries older than windowMs,
     * and returns the updated rolling sum.
     */
    public BigDecimal recordSlidingOut(long eventTimeMs, BigDecimal amount, long windowMs) {
        slidingWindow.addLast(new SlidingEntry(eventTimeMs, amount));
        slidingOutSum = slidingOutSum.add(amount);

        while (!slidingWindow.isEmpty() && (eventTimeMs - slidingWindow.peekFirst().timestampMs()) > windowMs) {
            SlidingEntry expired = slidingWindow.removeFirst();
            slidingOutSum = slidingOutSum.subtract(expired.amount());
        }
        return slidingOutSum;
    }

    public int getSlidingWindowSize() {
        return slidingWindow.size();
    }
}
