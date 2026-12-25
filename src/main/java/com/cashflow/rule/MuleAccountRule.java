package com.cashflow.rule;

import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.DomainConstraints;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.state.AccountState;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class MuleAccountRule implements AuditRule {

    private static final BigDecimal ONE_HUNDRED = BigDecimal.valueOf(100);

    private final BigDecimal ratioThreshold;

    public MuleAccountRule(
            @Value("${cashflow.audit.mule-ratio-threshold}") BigDecimal ratioThreshold
    ) {
        if (ratioThreshold == null
                || Math.abs((long) ratioThreshold.scale()) > DomainConstraints.MAX_DECIMAL_SCALE
                || ratioThreshold.compareTo(BigDecimal.ZERO) <= 0
                || ratioThreshold.compareTo(BigDecimal.ONE) > 0) {
            throw new IllegalArgumentException("ratioThreshold must be in (0, 1], got: " + ratioThreshold);
        }
        this.ratioThreshold = ratioThreshold;
    }

    public BigDecimal getRatioThreshold() {
        return ratioThreshold;
    }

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
        // Exact algebraic check: OUT / IN >= ratioThreshold  <=>  OUT >= IN * ratioThreshold (no division rounding error)
        if (totalOut.compareTo(totalIn.multiply(ratioThreshold)) < 0) {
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
