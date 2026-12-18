package com.cashflow.v3.rule;

import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.state.AccountState;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class CumulativeLimitRule implements AuditRule {

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.CUMULATIVE_LIMIT;
    }

    @Override
    public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config) {
        if (state == null
                || !RuleSupport.hasRequiredEventMetadata(event)
                || !RuleSupport.isActiveConfig(config)
                || event.direction() != Direction.OUT) {
            return Optional.empty();
        }
        if (state.hasTriggered(RuleCode.CUMULATIVE_LIMIT)) {
            return Optional.empty();
        }

        BigDecimal threshold = config.getThresholdAmount();
        BigDecimal cumulativeOut = state.getCumulativeOut();
        if (cumulativeOut.compareTo(threshold) <= 0) {
            return Optional.empty();
        }
        if (!state.markTriggered(RuleCode.CUMULATIVE_LIMIT)) {
            return Optional.empty();
        }

        String description = RuleSupport.truncateDescription(
                "Cumulative shift OUT sum " + RuleSupport.safeFormatAmount(cumulativeOut)
                        + " exceeds limit " + RuleSupport.safeFormatAmount(threshold)
        );

        return Optional.of(AlertEvent.builder()
                .transactionId(event.transactionId())
                .accountId(event.accountId())
                .ruleCode(RuleCode.CUMULATIVE_LIMIT)
                .violatedAmount(RuleSupport.clampDecimal19_2(cumulativeOut))
                .thresholdAmount(threshold)
                .description(description)
                .status(RuleSupport.DEFAULT_ALERT_STATUS)
                .eventTimestamp(event.timestamp())
                .createdAt(LocalDateTime.now())
                .build());
    }
}
