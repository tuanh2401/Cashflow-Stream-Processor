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
 * Detects accounts whose cumulative OUT volume in the shift exceeds the threshold.
 * Alerts at most once per account per batch.
 */
@Component
public class CumulativeLimitRule implements AmlRule {

    @Override
    public RuleCode getRuleCode() {
        return RuleCode.CUMULATIVE_LIMIT;
    }

    @Override
    public Optional<AlertEvent> evaluate(String batchName, TransactionEvent event, AccountState state, LimitConfig config) {
        if (event.direction() != Direction.OUT || state.isCumulativeAlerted()) {
            return Optional.empty();
        }
        if (state.getTotalOut().compareTo(config.getThresholdAmount()) > 0) {
            state.setCumulativeAlerted(true);
            return Optional.of(AlertEvent.open(
                    batchName,
                    event,
                    RuleCode.CUMULATIVE_LIMIT,
                    state.getTotalOut(),
                    config.getThresholdAmount(),
                    "Cumulative OUT exceeded limit: " + state.getTotalOut() + " > " + config.getThresholdAmount()
            ));
        }
        return Optional.empty();
    }
}
