package com.cashflow.v3.config;

import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.repository.LimitConfigRepository;
import java.math.BigDecimal;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

@Slf4j
@Order(2)
@Component
public class RuleConfigCache implements ApplicationRunner {

    private final LimitConfigRepository limitConfigRepository;
    private final Object reloadLock = new Object();
    private volatile Map<RuleCode, LimitConfig> configMap = Map.of();

    public RuleConfigCache(LimitConfigRepository limitConfigRepository) {
        if (limitConfigRepository == null) {
            throw new IllegalArgumentException("limitConfigRepository must not be null");
        }
        this.limitConfigRepository = limitConfigRepository;
    }

    @Override
    public void run(ApplicationArguments args) {
        reload();
    }

    public void reload() {
        synchronized (reloadLock) {
            List<LimitConfig> rows = limitConfigRepository.findAll();
            Map<RuleCode, LimitConfig> next = new EnumMap<>(RuleCode.class);
            if (rows != null) {
                for (LimitConfig row : rows) {
                    if (row == null || row.getRuleCode() == null) {
                        log.warn("Skipping malformed LIMIT_CONFIG row with null entry or null ruleCode");
                        continue;
                    }
                    if (row.getThresholdAmount() == null
                            || row.getThresholdAmount().compareTo(BigDecimal.ZERO) <= 0) {
                        log.warn("Skipping LIMIT_CONFIG row for {} due to non-positive/null thresholdAmount: {}",
                                row.getRuleCode(), row.getThresholdAmount());
                        continue;
                    }
                    LimitConfig previous = next.put(row.getRuleCode(), row);
                    if (previous != null) {
                        log.warn("Duplicate LIMIT_CONFIG row detected for {}; latest row wins", row.getRuleCode());
                    }
                }
            }
            Map<RuleCode, LimitConfig> snapshot = Collections.unmodifiableMap(next);
            this.configMap = snapshot;
            log.info("Atomically reloaded {} AML rule configs into RAM cache", snapshot.size());
        }
    }

    public Optional<LimitConfig> getConfig(RuleCode ruleCode) {
        if (ruleCode == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(this.configMap.get(ruleCode));
    }

    public Map<RuleCode, LimitConfig> getAllConfigs() {
        return this.configMap;
    }
}
