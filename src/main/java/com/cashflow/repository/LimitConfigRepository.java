package com.cashflow.repository;

import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface LimitConfigRepository extends JpaRepository<LimitConfig, Long> {

    Optional<LimitConfig> findByRuleCode(RuleCode ruleCode);
}
