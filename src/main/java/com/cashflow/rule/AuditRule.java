package com.cashflow.rule;

import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.state.AccountState;
import java.util.Optional;

public interface AuditRule {

    RuleCode getRuleCode();

    Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config);
}
