package com.cashflow.v3.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.repository.LimitConfigRepository;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.DefaultApplicationArguments;

@ExtendWith(MockitoExtension.class)
class LimitConfigInitializerTest {

    @Mock
    private LimitConfigRepository limitConfigRepository;

    private LimitConfigInitializer initializer;

    @BeforeEach
    void setUp() {
        initializer = new LimitConfigInitializer(limitConfigRepository);
    }

    @Test
    void run_emptyTable_seedsAllFourDefaultAmlRules() {
        when(limitConfigRepository.count()).thenReturn(0L);

        initializer.run(new DefaultApplicationArguments());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<LimitConfig>> captor = ArgumentCaptor.forClass(List.class);
        verify(limitConfigRepository).saveAll(captor.capture());

        List<LimitConfig> saved = captor.getValue();
        assertThat(saved).hasSize(4);

        Map<RuleCode, LimitConfig> byRule = saved.stream()
                .collect(Collectors.toMap(LimitConfig::getRuleCode, Function.identity()));

        assertThat(byRule.keySet()).containsExactlyInAnyOrder(
                RuleCode.SINGLE_LIMIT,
                RuleCode.SLIDING_LIMIT,
                RuleCode.CUMULATIVE_LIMIT,
                RuleCode.MULE_ACCOUNT
        );

        assertThat(byRule.get(RuleCode.SINGLE_LIMIT).getThresholdAmount())
                .isEqualByComparingTo(new BigDecimal("1000000000.00"));
        assertThat(byRule.get(RuleCode.SLIDING_LIMIT).getThresholdAmount())
                .isEqualByComparingTo(new BigDecimal("800000000.00"));
        assertThat(byRule.get(RuleCode.CUMULATIVE_LIMIT).getThresholdAmount())
                .isEqualByComparingTo(new BigDecimal("5000000000.00"));
        assertThat(byRule.get(RuleCode.MULE_ACCOUNT).getThresholdAmount())
                .isEqualByComparingTo(new BigDecimal("5000000000.00"));

        assertThat(saved).allSatisfy(cfg -> {
            assertThat(cfg.isEnabled()).isTrue();
            assertThat(cfg.getUpdatedAt()).isNotNull();
            assertThat(cfg.getDescription()).isNotBlank();
        });
    }

    @Test
    void run_nonEmptyTable_doesNotSeedDuplicates() {
        when(limitConfigRepository.count()).thenReturn(4L);

        initializer.run(new DefaultApplicationArguments());

        verify(limitConfigRepository, never()).saveAll(anyList());
    }
}
