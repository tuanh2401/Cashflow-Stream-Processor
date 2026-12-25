package com.cashflow.state;

import com.cashflow.domain.Direction;
import com.cashflow.domain.RuleCode;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.EnumSet;

public class AccountState {

    private final String accountId;
    private final SlidingWindowTracker slidingOutWindow;
    private final EnumSet<RuleCode> triggeredRules = EnumSet.noneOf(RuleCode.class);

    private BigDecimal cumulativeIn = BigDecimal.ZERO;
    private BigDecimal cumulativeOut = BigDecimal.ZERO;

    public AccountState(String accountId, long slidingWindowSeconds, int maxSlidingEntries) {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId must not be null or blank");
        }
        this.accountId = accountId;
        this.slidingOutWindow = new SlidingWindowTracker(slidingWindowSeconds, maxSlidingEntries);
    }

    public String getAccountId() {
        return accountId;
    }

    public synchronized void recordTransaction(Direction direction, BigDecimal amount, LocalDateTime timestamp) {
        if (direction == null) {
            throw new IllegalArgumentException("direction must not be null");
        }
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        if (timestamp == null) {
            throw new IllegalArgumentException("timestamp must not be null");
        }

        switch (direction) {
            case IN -> cumulativeIn = cumulativeIn.add(amount);
            case OUT -> {
                slidingOutWindow.recordAndGetSum(timestamp, amount);
                cumulativeOut = cumulativeOut.add(amount);
            }
        }
    }

    public synchronized BigDecimal getCumulativeIn() {
        return cumulativeIn;
    }

    public synchronized BigDecimal getCumulativeOut() {
        return cumulativeOut;
    }

    public synchronized CumulativeTotals getCumulativeTotals() {
        return new CumulativeTotals(cumulativeIn, cumulativeOut);
    }

    public synchronized BigDecimal getCurrentSlidingOutSum() {
        return slidingOutWindow.getCurrentSum();
    }

    public long getSlidingWindowSeconds() {
        return slidingOutWindow.getWindowSeconds();
    }

    public synchronized boolean hasTriggered(RuleCode ruleCode) {
        if (ruleCode == null) {
            return false;
        }
        return triggeredRules.contains(ruleCode);
    }

    public synchronized boolean markTriggered(RuleCode ruleCode) {
        if (ruleCode == null) {
            throw new IllegalArgumentException("ruleCode must not be null");
        }
        return triggeredRules.add(ruleCode);
    }

    public record CumulativeTotals(BigDecimal cumulativeIn, BigDecimal cumulativeOut) {
    }
}
