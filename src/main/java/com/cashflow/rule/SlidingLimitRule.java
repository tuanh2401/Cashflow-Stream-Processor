package com.cashflow.rule;

import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.Direction;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.state.AccountState;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class SlidingLimitRule implements AuditRule {

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.SLIDING_LIMIT;
    }

    @Override
    public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config) {
        if (state == null
                || !RuleSupport.hasRequiredEventMetadata(event)
                || !RuleSupport.isActiveConfig(config)
                || event.direction() != Direction.OUT) {
            return Optional.empty();
        }
        if (state.hasTriggered(RuleCode.SLIDING_LIMIT)) {
            return Optional.empty();
        }

        BigDecimal threshold = config.getThresholdAmount();
        BigDecimal slidingSum = state.getCurrentSlidingOutSum();
        if (slidingSum.compareTo(threshold) <= 0) {
            return Optional.empty();
        }
        if (!state.markTriggered(RuleCode.SLIDING_LIMIT)) {
            return Optional.empty();
        }

        String description = RuleSupport.truncateDescription(
                "Rolling " + state.getSlidingWindowSeconds() + "s OUT sum "
                        + RuleSupport.safeFormatAmount(slidingSum)
                        + " exceeds limit " + RuleSupport.safeFormatAmount(threshold)
        );

        return Optional.of(AlertEvent.builder()
                .transactionId(event.transactionId())
                .accountId(event.accountId())
                .ruleCode(RuleCode.SLIDING_LIMIT)
                .violatedAmount(RuleSupport.clampDecimal19_2(slidingSum))
                .thresholdAmount(threshold)
                .description(description)
                .status(RuleSupport.DEFAULT_ALERT_STATUS)
                .eventTimestamp(event.timestamp())
                .createdAt(LocalDateTime.now())
                .build());
    }
}
