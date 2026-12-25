package com.cashflow.state;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Comparator;
import java.util.PriorityQueue;

public class SlidingWindowTracker {

    public static final long MAX_WINDOW_SECONDS = 31_622_400L; // 366 days

    private static final Comparator<WindowEntry> ENTRY_COMPARATOR = Comparator
            .comparing(WindowEntry::timestamp)
            .thenComparingLong(WindowEntry::sequence);

    private final long windowSeconds;
    private final int maxEntries;
    private final PriorityQueue<WindowEntry> minHeap;

    private BigDecimal windowSum = BigDecimal.ZERO;
    private LocalDateTime watermark;
    private long sequenceCounter;

    public SlidingWindowTracker(long windowSeconds, int maxEntries) {
        if (windowSeconds <= 0 || windowSeconds > MAX_WINDOW_SECONDS) {
            throw new IllegalArgumentException(
                    "windowSeconds must be in [1, " + MAX_WINDOW_SECONDS + "], got: " + windowSeconds);
        }
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive, got: " + maxEntries);
        }
        this.windowSeconds = windowSeconds;
        this.maxEntries = maxEntries;
        this.minHeap = new PriorityQueue<>(ENTRY_COMPARATOR);
    }

    public BigDecimal recordAndGetSum(LocalDateTime eventTimestamp, BigDecimal amount) {
        if (eventTimestamp == null) {
            throw new IllegalArgumentException("eventTimestamp must not be null");
        }
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }

        if (watermark != null && eventTimestamp.isBefore(safeMinusSeconds(watermark, windowSeconds))) {
            return windowSum;
        }

        LocalDateTime candidateWatermark = (watermark == null || eventTimestamp.isAfter(watermark))
                ? eventTimestamp
                : watermark;
        LocalDateTime cutoff = safeMinusSeconds(candidateWatermark, windowSeconds);

        watermark = candidateWatermark;
        minHeap.offer(new WindowEntry(eventTimestamp, amount, sequenceCounter++));
        windowSum = windowSum.add(amount);

        while (!minHeap.isEmpty() && minHeap.peek().timestamp().isBefore(cutoff)) {
            WindowEntry expired = minHeap.poll();
            windowSum = windowSum.subtract(expired.amount());
        }

        while (minHeap.size() > maxEntries) {
            WindowEntry evicted = minHeap.poll();
            windowSum = windowSum.subtract(evicted.amount());
        }

        return windowSum;
    }

    public BigDecimal getCurrentSum() {
        return windowSum;
    }

    public int size() {
        return minHeap.size();
    }

    public LocalDateTime getWatermark() {
        return watermark;
    }

    public long getWindowSeconds() {
        return windowSeconds;
    }

    private static LocalDateTime safeMinusSeconds(LocalDateTime base, long seconds) {
        LocalDateTime minSafe = LocalDateTime.MIN.plusSeconds(seconds);
        return base.isBefore(minSafe) ? LocalDateTime.MIN : base.minusSeconds(seconds);
    }

    private record WindowEntry(LocalDateTime timestamp, BigDecimal amount, long sequence) {
    }
}
