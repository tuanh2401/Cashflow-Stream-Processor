package com.cashflow.v2.rule.impl;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.rule.AmlRule;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.ZoneOffset;
import java.util.Optional;

/**
 * Detects rapid OUT withdrawals exceeding the threshold within a 60-second sliding window.
 * Alerts at most once per account per batch.
 */
@Component
public class SlidingLimitRule implements AmlRule {

    private static final int DEFAULT_WINDOW_SECONDS = 60;

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.SLIDING_LIMIT;
    }

    @Override
    public Optional<AlertEvent> evaluate(String batchName, TransactionEvent event, AccountState state, LimitConfig config) {
        if (event.direction() != Direction.OUT || state.isSlidingAlerted()) {
            return Optional.empty();
        }

        int windowSeconds = config.getWindowSeconds() != null ? config.getWindowSeconds() : DEFAULT_WINDOW_SECONDS;
        long windowMs = windowSeconds * 1000L;
        long eventTimeMs = event.timestamp().toInstant(ZoneOffset.UTC).toEpochMilli();

        BigDecimal rollingSum = state.recordSlidingOut(eventTimeMs, event.amount(), windowMs);
        if (rollingSum.compareTo(config.getThresholdAmount()) > 0) {
            state.setSlidingAlerted(true);
            return Optional.of(AlertEvent.open(
                    batchName,
                    event,
                    RuleCode.SLIDING_LIMIT,
                    rollingSum,
                    config.getThresholdAmount(),
                    "Sliding " + windowSeconds + "s OUT total exceeded limit: " + rollingSum + " > " + config.getThresholdAmount()
            ));
        }
        return Optional.empty();
    }
}
