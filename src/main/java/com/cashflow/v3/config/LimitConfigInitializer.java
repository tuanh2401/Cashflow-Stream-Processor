package com.cashflow.v3.config;

import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.repository.LimitConfigRepository;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

@Slf4j
@Order(1)
@Component
public class LimitConfigInitializer implements ApplicationRunner {

    private static final BigDecimal SINGLE_LIMIT_DEFAULT = new BigDecimal("1000000000.00");
    private static final BigDecimal SLIDING_LIMIT_DEFAULT = new BigDecimal("800000000.00");
    private static final BigDecimal CUMULATIVE_LIMIT_DEFAULT = new BigDecimal("5000000000.00");
    private static final BigDecimal MULE_ACCOUNT_DEFAULT = new BigDecimal("5000000000.00");

    private final LimitConfigRepository limitConfigRepository;

    public LimitConfigInitializer(LimitConfigRepository limitConfigRepository) {
        this.limitConfigRepository = limitConfigRepository;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (limitConfigRepository.count() > 0) {
            log.info("LIMIT_CONFIG already populated, skipping default seed");
            return;
        }

        LocalDateTime now = LocalDateTime.now();
        List<LimitConfig> defaults = List.of(
                LimitConfig.builder()
                        .ruleCode(RuleCode.SINGLE_LIMIT)
                        .thresholdAmount(SINGLE_LIMIT_DEFAULT)
                        .enabled(true)
                        .description("Single OUT transaction exceeding 1,000,000,000 VND")
                        .updatedAt(now)
                        .build(),
                LimitConfig.builder()
                        .ruleCode(RuleCode.SLIDING_LIMIT)
                        .thresholdAmount(SLIDING_LIMIT_DEFAULT)
                        .enabled(true)
                        .description("Rolling 60s OUT sum exceeding 800,000,000 VND")
                        .updatedAt(now)
                        .build(),
                LimitConfig.builder()
                        .ruleCode(RuleCode.CUMULATIVE_LIMIT)
                        .thresholdAmount(CUMULATIVE_LIMIT_DEFAULT)
                        .enabled(true)
                        .description("Shift cumulative OUT sum exceeding 5,000,000,000 VND")
                        .updatedAt(now)
                        .build(),
                LimitConfig.builder()
                        .ruleCode(RuleCode.MULE_ACCOUNT)
                        .thresholdAmount(MULE_ACCOUNT_DEFAULT)
                        .enabled(true)
                        .description("IN >= 5B, OUT >= 5B and OUT >= 90% IN")
                        .updatedAt(now)
                        .build()
        );
        limitConfigRepository.saveAll(defaults);
        log.info("Seeded {} default AML rules into LIMIT_CONFIG", defaults.size());
    }
}
