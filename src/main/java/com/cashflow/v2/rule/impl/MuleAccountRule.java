package com.cashflow.v2.rule.impl;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.rule.AmlRule;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Detects mule accounts where total IN >= threshold, total OUT >= threshold, and OUT/IN >= ratioPercent (default 90%).
 * Evaluated on both IN and OUT events; alerts at most once per account per batch.
 */
@Component
public class MuleAccountRule implements AmlRule {

    private static final int DEFAULT_RATIO_PERCENT = 90;
    private static final BigDecimal HUNDRED = BigDecimal.valueOf(100);

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.MULE_ACCOUNT;
    }

    @Override
    public Optional<AlertEvent> evaluate(String batchName, TransactionEvent event, AccountState state, LimitConfig config) {
        if (state.isMuleAlerted()) {
            return Optional.empty();
        }

        BigDecimal threshold = config.getThresholdAmount();
        int ratioPercent = config.getRatioPercent() != null ? config.getRatioPercent() : DEFAULT_RATIO_PERCENT;

        BigDecimal totalIn = state.getTotalIn();
        BigDecimal totalOut = state.getTotalOut();

        if (totalIn.compareTo(threshold) >= 0
                && totalOut.compareTo(threshold) >= 0
                && totalOut.multiply(HUNDRED).compareTo(totalIn.multiply(BigDecimal.valueOf(ratioPercent))) >= 0) {
            state.setMuleAlerted(true);
            return Optional.of(AlertEvent.open(
                    batchName,
                    event,
                    RuleCode.MULE_ACCOUNT,
                    totalOut,
                    threshold,
                    "Mule account detected: IN=" + totalIn + ", OUT=" + totalOut + " (>= " + ratioPercent + "%)"
            ));
        }
        return Optional.empty();
    }
}
