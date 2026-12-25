package com.cashflow.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.repository.LimitConfigRepository;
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
        initializer = new LimitConfigInitializer(limitConfigRepository, 60L, new BigDecimal("0.90"));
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

    @Test
    void run_customSlidingWindowAndMuleRatio_descriptionsReflectConfiguredValues() {
        LimitConfigInitializer customInitializer =
                new LimitConfigInitializer(limitConfigRepository, 90L, new BigDecimal("0.85"));
        when(limitConfigRepository.count()).thenReturn(0L);

        customInitializer.run(new DefaultApplicationArguments());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<LimitConfig>> captor = ArgumentCaptor.forClass(List.class);
        verify(limitConfigRepository).saveAll(captor.capture());

        Map<RuleCode, LimitConfig> byRule = captor.getValue().stream()
                .collect(Collectors.toMap(LimitConfig::getRuleCode, Function.identity()));
        assertThat(byRule.get(RuleCode.SLIDING_LIMIT).getDescription()).contains("90s");
        assertThat(byRule.get(RuleCode.MULE_ACCOUNT).getDescription()).contains("85%");
    }

    @Test
    void constructor_invalidSlidingWindowOrMuleRatio_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new LimitConfigInitializer(null, 60L, new BigDecimal("0.90")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LimitConfigInitializer(limitConfigRepository, 0L, new BigDecimal("0.90")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LimitConfigInitializer(
                limitConfigRepository, com.cashflow.state.SlidingWindowTracker.MAX_WINDOW_SECONDS + 1, new BigDecimal("0.90")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LimitConfigInitializer(limitConfigRepository, 60L, BigDecimal.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LimitConfigInitializer(limitConfigRepository, 60L, new BigDecimal("1.50")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LimitConfigInitializer(limitConfigRepository, 60L, new BigDecimal("1E-100000000")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
