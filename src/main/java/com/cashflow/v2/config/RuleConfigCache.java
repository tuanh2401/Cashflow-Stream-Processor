package com.cashflow.v2.config;

import com.cashflow.v2.domain.model.LimitConfig;
import com.cashflow.v2.domain.model.RuleCode;
import com.cashflow.v2.repository.LimitConfigRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Loads LIMIT_CONFIG into RAM at startup to guarantee zero DB queries in the 1M-tx hot path.
 * Seeds default rules automatically if LIMIT_CONFIG is empty.
 */
@Component
public class RuleConfigCache implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RuleConfigCache.class);

    private final LimitConfigRepository limitConfigRepository;
    private final Map<RuleCode, LimitConfig> cache = new ConcurrentHashMap<>();

    public RuleConfigCache(LimitConfigRepository limitConfigRepository) {
        this.limitConfigRepository = limitConfigRepository;
    }

    @Override
    @Transactional
    public void run(ApplicationArguments args) {
        seedIfEmpty();
        reload();
    }

    public void seedIfEmpty() {
        if (limitConfigRepository.count() == 0) {
            List<LimitConfig> defaults = List.of(
                    LimitConfig.builder()
                            .ruleCode(RuleCode.SINGLE_LIMIT)
                            .thresholdAmount(new BigDecimal("1000000000.00"))
                            .enabled(true)
                            .description("Single OUT transaction > 1,000,000,000 VND")
                            .build(),
                    LimitConfig.builder()
                            .ruleCode(RuleCode.SLIDING_LIMIT)
                            .thresholdAmount(new BigDecimal("800000000.00"))
                            .windowSeconds(60)
                            .enabled(true)
                            .description("Total OUT within 60s sliding window > 800,000,000 VND")
                            .build(),
                    LimitConfig.builder()
                            .ruleCode(RuleCode.CUMULATIVE_LIMIT)
                            .thresholdAmount(new BigDecimal("5000000000.00"))
                            .enabled(true)
                            .description("Cumulative OUT in shift > 5,000,000,000 VND")
                            .build(),
                    LimitConfig.builder()
                            .ruleCode(RuleCode.MULE_ACCOUNT)
                            .thresholdAmount(new BigDecimal("5000000000.00"))
                            .ratioPercent(90)
                            .enabled(true)
                            .description("IN >= 5B, OUT >= 5B, and OUT/IN >= 90%")
                            .build()
            );
            limitConfigRepository.saveAll(defaults);
            log.info("Seeded {} default AML rule configurations into LIMIT_CONFIG", defaults.size());
        }
    }

    public void reload() {
        List<LimitConfig> configs = limitConfigRepository.findAll();
        cache.clear();
        for (LimitConfig config : configs) {
            cache.put(config.getRuleCode(), config);
        }
        log.info("Loaded {} AML rule configurations into RAM cache", cache.size());
    }

    public Optional<LimitConfig> getConfig(RuleCode ruleCode) {
        return Optional.ofNullable(cache.get(ruleCode));
    }

    /**
     * Allows unit tests or programmatic setup to populate cache without a database.
     */
    public void putForTest(LimitConfig config) {
        cache.put(config.getRuleCode(), config);
    }
}
