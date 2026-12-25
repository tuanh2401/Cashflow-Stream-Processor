package com.cashflow.api.dto;

import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import java.math.BigDecimal;
import java.time.LocalDateTime;

public record LimitConfigResponse(
        RuleCode ruleCode,
        BigDecimal thresholdAmount,
        boolean enabled,
        String description,
        LocalDateTime updatedAt
) {

    public static LimitConfigResponse from(LimitConfig config) {
        return new LimitConfigResponse(
                config.getRuleCode(),
                config.getThresholdAmount(),
                config.isEnabled(),
                config.getDescription(),
                config.getUpdatedAt()
        );
    }
}
