package com.example.cashflowproject.repository;

import com.example.cashflowproject.entity.LimitConfig;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface LimitConfigRepository extends JpaRepository<LimitConfig, Long> {
    Optional<LimitConfig> findByRuleType(String  ruleType);
}
