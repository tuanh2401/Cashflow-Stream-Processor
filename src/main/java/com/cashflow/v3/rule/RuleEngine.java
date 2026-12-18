package com.cashflow.v3.rule;

import com.cashflow.v3.config.RuleConfigCache;
import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.state.AccountState;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class RuleEngine {

    private final List<AuditRule> rules;
    private final RuleConfigCache ruleConfigCache;

    public RuleEngine(List<AuditRule> rules, RuleConfigCache ruleConfigCache) {
        if (rules == null) {
            throw new IllegalArgumentException("rules must not be null");
        }
        if (ruleConfigCache == null) {
            throw new IllegalArgumentException("ruleConfigCache must not be null");
        }
        this.rules = rules.stream().filter(Objects::nonNull).toList();
        this.ruleConfigCache = ruleConfigCache;
    }

    public List<AlertEvent> evaluate(TransactionEvent event, AccountState state, String batchName) {
        if (event == null) {
            throw new IllegalArgumentException("event must not be null");
        }
        if (state == null) {
            throw new IllegalArgumentException("state must not be null");
        }
        if (batchName == null || batchName.isBlank() || batchName.length() > RuleSupport.MAX_BATCH_NAME_LENGTH) {
            throw new IllegalArgumentException("batchName must be non-blank and <= "
                    + RuleSupport.MAX_BATCH_NAME_LENGTH + " chars");
        }
        if (!RuleSupport.hasRequiredEventMetadata(event)) {
            return List.of();
        }

        List<AlertEvent> alerts = null;
        for (int i = 0, size = rules.size(); i < size; i++) {
            AuditRule rule = rules.get(i);
            RuleCode code = rule.getRuleCode();
            if (code == null) {
                continue;
            }
            Optional<LimitConfig> configOpt = ruleConfigCache.getConfig(code);
            if (configOpt.isEmpty()) {
                continue;
            }
            LimitConfig config = configOpt.get();
            if (!RuleSupport.isActiveConfig(config)) {
                continue;
            }
            Optional<AlertEvent> alertOpt;
            try {
                alertOpt = rule.evaluate(event, state, config);
            } catch (RuntimeException ex) {
                log.error("AML rule {} threw unexpected exception for txId={}, accountId={}; isolating failure",
                        code, event.transactionId(), event.accountId(), ex);
                continue;
            }
            if (alertOpt != null && alertOpt.isPresent()) {
                AlertEvent alert = alertOpt.get();
                if (alert.getBatchName() == null || alert.getBatchName().isBlank()) {
                    alert.setBatchName(batchName);
                }
                if (alert.getRuleCode() == null) {
                    alert.setRuleCode(code);
                }
                alert.setDescription(RuleSupport.truncateDescription(alert.getDescription()));
                if (alerts == null) {
                    alerts = new ArrayList<>(2);
                }
                alerts.add(alert);
            }
        }
        return alerts == null ? List.of() : alerts;
    }
}
