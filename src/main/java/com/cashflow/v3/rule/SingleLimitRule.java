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
public class SingleLimitRule implements AuditRule {

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.SINGLE_LIMIT;
    }

    @Override
    public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config) {
        if (!RuleSupport.hasRequiredEventMetadata(event)
                || !RuleSupport.isActiveConfig(config)
                || event.direction() != Direction.OUT) {
            return Optional.empty();
        }
        BigDecimal amount = event.amount();
        BigDecimal threshold = config.getThresholdAmount();
        if (amount == null || amount.compareTo(threshold) <= 0) {
            return Optional.empty();
        }

        String description = RuleSupport.truncateDescription(
                "Single OUT transaction " + RuleSupport.safeFormatAmount(amount)
                        + " exceeds limit " + RuleSupport.safeFormatAmount(threshold)
        );

        return Optional.of(AlertEvent.builder()
                .transactionId(event.transactionId())
                .accountId(event.accountId())
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .violatedAmount(RuleSupport.clampDecimal19_2(amount))
                .thresholdAmount(threshold)
                .description(description)
                .status(RuleSupport.DEFAULT_ALERT_STATUS)
                .eventTimestamp(event.timestamp())
                .createdAt(LocalDateTime.now())
                .build());
    }
}
