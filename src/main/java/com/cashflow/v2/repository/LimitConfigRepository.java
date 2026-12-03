package com.cashflow.v2.repository;

import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

/**
 * Spring Data JPA repository for dbo.LIMIT_CONFIG.
 */
public interface LimitConfigRepository extends JpaRepository<LimitConfig, Long> {

    Optional<LimitConfig> findByRuleCode(RuleCode ruleCode);
}
