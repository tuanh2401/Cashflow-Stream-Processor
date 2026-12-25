package com.cashflow.config;

import com.cashflow.domain.DomainConstraints;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.repository.LimitConfigRepository;
import com.cashflow.state.SlidingWindowTracker;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

@Slf4j
@Order(1)
@Component
public class LimitConfigInitializer implements ApplicationRunner {

    private static final BigDecimal ONE_HUNDRED = BigDecimal.valueOf(100);
    private static final BigDecimal SINGLE_LIMIT_DEFAULT = new BigDecimal("1000000000.00");
    private static final BigDecimal SLIDING_LIMIT_DEFAULT = new BigDecimal("800000000.00");
    private static final BigDecimal CUMULATIVE_LIMIT_DEFAULT = new BigDecimal("5000000000.00");
    private static final BigDecimal MULE_ACCOUNT_DEFAULT = new BigDecimal("5000000000.00");

    private final LimitConfigRepository limitConfigRepository;
    private final long slidingWindowSeconds;
    private final BigDecimal muleRatioThreshold;

    public LimitConfigInitializer(
            LimitConfigRepository limitConfigRepository,
            @Value("${cashflow.audit.sliding-window-seconds}") long slidingWindowSeconds,
            @Value("${cashflow.audit.mule-ratio-threshold}") BigDecimal muleRatioThreshold
    ) {
        if (limitConfigRepository == null) {
            throw new IllegalArgumentException("limitConfigRepository must not be null");
        }
        if (slidingWindowSeconds <= 0 || slidingWindowSeconds > SlidingWindowTracker.MAX_WINDOW_SECONDS) {
            throw new IllegalArgumentException(
                    "slidingWindowSeconds must be in [1, " + SlidingWindowTracker.MAX_WINDOW_SECONDS + "]");
        }
        if (muleRatioThreshold == null
                || Math.abs((long) muleRatioThreshold.scale()) > DomainConstraints.MAX_DECIMAL_SCALE
                || muleRatioThreshold.compareTo(BigDecimal.ZERO) <= 0
                || muleRatioThreshold.compareTo(BigDecimal.ONE) > 0) {
            throw new IllegalArgumentException("muleRatioThreshold must be in (0, 1], got: " + muleRatioThreshold);
        }
        this.limitConfigRepository = limitConfigRepository;
        this.slidingWindowSeconds = slidingWindowSeconds;
        this.muleRatioThreshold = muleRatioThreshold;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (limitConfigRepository.count() > 0) {
            log.info("LIMIT_CONFIG already populated, skipping default seed");
            return;
        }

        LocalDateTime now = LocalDateTime.now();
        String muleRatioPct = muleRatioThreshold.multiply(ONE_HUNDRED).stripTrailingZeros().toPlainString();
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
                        .description("Rolling " + slidingWindowSeconds + "s OUT sum exceeding 800,000,000 VND")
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
                        .description("IN >= 5B, OUT >= 5B and OUT >= " + muleRatioPct + "% IN")
                        .updatedAt(now)
                        .build()
        );
        limitConfigRepository.saveAll(defaults);
        log.info("Seeded {} default AML rules into LIMIT_CONFIG", defaults.size());
    }
}
