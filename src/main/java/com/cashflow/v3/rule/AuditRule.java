package com.cashflow.v3.rule;

import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.state.AccountState;
import java.util.Optional;

public interface AuditRule {

    RuleCode getRuleCode();

    Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config);
}
