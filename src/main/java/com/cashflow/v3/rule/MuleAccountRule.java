package com.cashflow.v3.rule;

import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.state.AccountState;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class MuleAccountRule implements AuditRule {

    private static final BigDecimal RATIO_THRESHOLD = new BigDecimal("0.90");
    private static final BigDecimal ONE_HUNDRED = BigDecimal.valueOf(100);

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.MULE_ACCOUNT;
    }

    @Override
    public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config) {
        if (state == null
                || !RuleSupport.hasRequiredEventMetadata(event)
                || !RuleSupport.isActiveConfig(config)) {
            return Optional.empty();
        }
        if (state.hasTriggered(RuleCode.MULE_ACCOUNT)) {
            return Optional.empty();
        }

        BigDecimal threshold = config.getThresholdAmount();
        AccountState.CumulativeTotals totals = state.getCumulativeTotals();
        BigDecimal totalIn = totals.cumulativeIn();
        BigDecimal totalOut = totals.cumulativeOut();

        if (totalIn.compareTo(BigDecimal.ZERO) <= 0
                || totalIn.compareTo(threshold) < 0
                || totalOut.compareTo(threshold) < 0) {
            return Optional.empty();
        }
        // Exact algebraic check: OUT / IN >= 0.90  <=>  OUT >= IN * 0.90 (no division rounding error)
        if (totalOut.compareTo(totalIn.multiply(RATIO_THRESHOLD)) < 0) {
            return Optional.empty();
        }
        if (!state.markTriggered(RuleCode.MULE_ACCOUNT)) {
            return Optional.empty();
        }

        BigDecimal ratioPct = totalOut.multiply(ONE_HUNDRED)
                .divide(totalIn, 2, RoundingMode.HALF_UP);
        String description = RuleSupport.truncateDescription(
                "Mule account detected: IN=" + RuleSupport.safeFormatAmount(totalIn)
                        + ", OUT=" + RuleSupport.safeFormatAmount(totalOut)
                        + ", ratio=" + RuleSupport.safeFormatAmount(ratioPct) + "%"
        );

        return Optional.of(AlertEvent.builder()
                .transactionId(event.transactionId())
                .accountId(event.accountId())
                .ruleCode(RuleCode.MULE_ACCOUNT)
                .violatedAmount(RuleSupport.clampDecimal19_2(totalOut))
                .thresholdAmount(threshold)
                .description(description)
                .status(RuleSupport.DEFAULT_ALERT_STATUS)
                .eventTimestamp(event.timestamp())
                .createdAt(LocalDateTime.now())
                .build());
    }
}
