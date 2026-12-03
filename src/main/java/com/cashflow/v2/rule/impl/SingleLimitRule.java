package com.cashflow.v2.rule.impl;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import com.cashflow.v2.rule.AmlRule;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * Detects single OUT transactions strictly exceeding the configured threshold.
 */
@Component
public class SingleLimitRule implements AmlRule {

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.SINGLE_LIMIT;
    }

    @Override
    public Optional<AlertEvent> evaluate(String batchName, TransactionEvent event, AccountState state, LimitConfig config) {
        if (event.direction() != Direction.OUT) {
            return Optional.empty();
        }
        if (event.amount().compareTo(config.getThresholdAmount()) > 0) {
            return Optional.of(AlertEvent.open(
                    batchName,
                    event,
                    RuleCode.SINGLE_LIMIT,
                    event.amount(),
                    config.getThresholdAmount(),
                    "Single OUT transaction exceeded limit: " + event.amount() + " > " + config.getThresholdAmount()
            ));
        }
        return Optional.empty();
    }
}
