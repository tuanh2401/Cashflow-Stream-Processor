package com.cashflow.v3.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.repository.LimitConfigRepository;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.dao.DataAccessResourceFailureException;

@ExtendWith(MockitoExtension.class)
class RuleConfigCacheTest {

    @Mock
    private LimitConfigRepository limitConfigRepository;

    private RuleConfigCache cache;

    @BeforeEach
    void setUp() {
        cache = new RuleConfigCache(limitConfigRepository);
    }

    @Test
    void reload_validConfigs_populatesCacheAndSupportsLookup() {
        LimitConfig single = config(RuleCode.SINGLE_LIMIT, "1000000000.00", true);
        LimitConfig sliding = config(RuleCode.SLIDING_LIMIT, "800000000.00", true);
        when(limitConfigRepository.findAll()).thenReturn(List.of(single, sliding));

        cache.reload();

        assertThat(cache.getConfig(RuleCode.SINGLE_LIMIT)).contains(single);
        assertThat(cache.getConfig(RuleCode.SLIDING_LIMIT)).contains(sliding);
        assertThat(cache.getConfig(RuleCode.CUMULATIVE_LIMIT)).isEmpty();
        assertThat(cache.getAllConfigs()).hasSize(2);
    }

    @Test
    void run_delegatesToReloadOnStartup() {
        LimitConfig mule = config(RuleCode.MULE_ACCOUNT, "5000000000.00", true);
        when(limitConfigRepository.findAll()).thenReturn(List.of(mule));

        cache.run(new DefaultApplicationArguments());

        assertThat(cache.getConfig(RuleCode.MULE_ACCOUNT)).contains(mule);
    }

    @Test
    void getConfig_nullRuleCode_returnsEmpty() {
        assertThat(cache.getConfig(null)).isEmpty();
    }

    @Test
    void getAllConfigs_returnsUnmodifiableSnapshot() {
        LimitConfig single = config(RuleCode.SINGLE_LIMIT, "1000000000.00", true);
        when(limitConfigRepository.findAll()).thenReturn(List.of(single));
        cache.reload();

        Map<RuleCode, LimitConfig> snapshot = cache.getAllConfigs();

        assertThatThrownBy(() -> snapshot.put(RuleCode.MULE_ACCOUNT, single))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void reload_filtersNullNullRuleCodeAndInvalidThresholdsDefensively() {
        LimitConfig valid = config(RuleCode.SINGLE_LIMIT, "1000000000.00", true);
        LimitConfig nullCode = LimitConfig.builder()
                .ruleCode(null)
                .thresholdAmount(new BigDecimal("100.00"))
                .enabled(true)
                .updatedAt(LocalDateTime.now())
                .build();
        LimitConfig nullThreshold = LimitConfig.builder()
                .ruleCode(RuleCode.SLIDING_LIMIT)
                .thresholdAmount(null)
                .enabled(true)
                .updatedAt(LocalDateTime.now())
                .build();
        LimitConfig zeroThreshold = config(RuleCode.CUMULATIVE_LIMIT, "0.00", true);
        LimitConfig negativeThreshold = config(RuleCode.MULE_ACCOUNT, "-500.00", true);

        when(limitConfigRepository.findAll())
                .thenReturn(Arrays.asList(null, nullCode, nullThreshold, zeroThreshold, negativeThreshold, valid));

        cache.reload();

        assertThat(cache.getAllConfigs()).containsOnlyKeys(RuleCode.SINGLE_LIMIT);
    }

    @Test
    void reload_repositoryFails_preservesPreviousSnapshotAndPropagatesException() {
        LimitConfig original = config(RuleCode.SINGLE_LIMIT, "1000000000.00", true);
        when(limitConfigRepository.findAll())
                .thenReturn(List.of(original))
                .thenThrow(new DataAccessResourceFailureException("SQL Server unavailable"));

        cache.reload();
        assertThat(cache.getConfig(RuleCode.SINGLE_LIMIT)).contains(original);

        assertThatThrownBy(() -> cache.reload())
                .isInstanceOf(DataAccessResourceFailureException.class);
        assertThat(cache.getConfig(RuleCode.SINGLE_LIMIT)).contains(original);
    }

    @Test
    void reload_updatesThresholdAtomicallyOnSubsequentCall() {
        LimitConfig v1 = config(RuleCode.SINGLE_LIMIT, "1000000000.00", true);
        LimitConfig v2 = config(RuleCode.SINGLE_LIMIT, "2000000000.00", true);
        when(limitConfigRepository.findAll()).thenReturn(List.of(v1), List.of(v2));

        cache.reload();
        assertThat(cache.getConfig(RuleCode.SINGLE_LIMIT).orElseThrow().getThresholdAmount())
                .isEqualByComparingTo("1000000000.00");

        cache.reload();
        assertThat(cache.getConfig(RuleCode.SINGLE_LIMIT).orElseThrow().getThresholdAmount())
                .isEqualByComparingTo("2000000000.00");
    }

    private LimitConfig config(RuleCode code, String threshold, boolean enabled) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(enabled)
                .updatedAt(LocalDateTime.now())
                .build();
    }
}
