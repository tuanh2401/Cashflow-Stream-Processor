package com.cashflow.v3.repository;

import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface LimitConfigRepository extends JpaRepository<LimitConfig, Long> {

    Optional<LimitConfig> findByRuleCode(RuleCode ruleCode);
}
