package com.example.cashflowproject.rule;

import com.example.cashflowproject.entity.LimitConfig;
import com.example.cashflowproject.repository.LimitConfigRepository;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;

@Slf4j
@RequiredArgsConstructor
public abstract class AbstractLimitRule implements LimitRule {
    protected final LimitConfigRepository limitConfigRepository;
    protected BigDecimal threshold;
    protected boolean active = false;
    protected abstract String getRuleType(); //class tu dinh nghia rule cua minh
    @PostConstruct
    public void init(){
        String ruleType = getRuleType();
        LimitConfig config = limitConfigRepository.findByRuleType(ruleType)
                .orElseThrow(() -> new IllegalStateException("Cảnh báo : Chưa cấu hình " + ruleType + "trong db"));
        this.threshold = config.getThresholdAmount();
        this.active = "ACTIVE".equalsIgnoreCase(config.getStatus());
        if (this.active) {
            log.info(">>> [{}] BẬT (ACTIVE) với hạn mức từ DB: {} VND", ruleType, this.threshold);
        } else {
            log.warn(">>> [{}] TẮT (INACTIVE) - Luật này sẽ bị bỏ qua!", ruleType);
        }
    }

}
