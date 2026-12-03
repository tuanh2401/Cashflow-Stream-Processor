package com.cashflow.v2.rule;

import com.cashflow.v2.config.RuleConfigCache;
import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Orchestrates all registered AmlRule implementations using cached RAM configurations.
 */
@Component
@RequiredArgsConstructor
public class RuleEngine {

    private final List<AmlRule> rules;
    private final RuleConfigCache ruleConfigCache;

    public List<AlertEvent> evaluateAll(String batchName, TransactionEvent event, AccountState state) {
        List<AlertEvent> alerts = new ArrayList<>();
        for (AmlRule rule : rules) {
            Optional<LimitConfig> configOpt = ruleConfigCache.getConfig(rule.getRuleCode());
            if (configOpt.isEmpty() || !configOpt.get().isEnabled()) {
                continue;
            }
            rule.evaluate(batchName, event, state, configOpt.get()).ifPresent(alerts::add);
        }
        return alerts;
    }
}
