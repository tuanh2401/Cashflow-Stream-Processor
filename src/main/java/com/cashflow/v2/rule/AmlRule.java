package com.cashflow.v2.rule;

import com.cashflow.v2.domain.model.AlertEvent;
import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.domain.state.AccountState;

import java.util.Optional;

/**
 * Extension point for AML audit rules (Open-Closed Principle).
 * New rules can be added as Spring components without modifying RuleEngine.
 */
public interface AmlRule {

    RuleCode getRuleCode();

    Optional<AlertEvent> evaluate(String batchName, TransactionEvent event, AccountState state, LimitConfig config);
}
