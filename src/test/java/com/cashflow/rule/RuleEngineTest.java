package com.cashflow.rule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.cashflow.config.RuleConfigCache;
import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.Direction;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.state.AccountState;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RuleEngineTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 30, 0);

    private RuleConfigCache cache;
    private RuleEngine engine;

    @BeforeEach
    void setUp() {
        cache = mock(RuleConfigCache.class);
        when(cache.getConfig(RuleCode.SINGLE_LIMIT)).thenReturn(Optional.of(config(RuleCode.SINGLE_LIMIT, "1000000000.00", true)));
        when(cache.getConfig(RuleCode.SLIDING_LIMIT)).thenReturn(Optional.of(config(RuleCode.SLIDING_LIMIT, "800000000.00", true)));
        when(cache.getConfig(RuleCode.CUMULATIVE_LIMIT)).thenReturn(Optional.of(config(RuleCode.CUMULATIVE_LIMIT, "5000000000.00", true)));
        when(cache.getConfig(RuleCode.MULE_ACCOUNT)).thenReturn(Optional.of(config(RuleCode.MULE_ACCOUNT, "5000000000.00", true)));

        engine = new RuleEngine(
                List.of(new SingleLimitRule(), new SlidingLimitRule(), new CumulativeLimitRule(),
                        new MuleAccountRule(new BigDecimal("0.90"))),
                cache
        );
    }

    @Test
    void evaluate_singleMassiveOutMatchingAllRules_returnsAllAlertsWithBatchName() {
        AccountState state = new AccountState("ACC-ALL", 60, 1000);
        state.recordTransaction(Direction.IN, new BigDecimal("6000000000.00"), T0);
        TransactionEvent outTx = new TransactionEvent("TXN-BIG", "ACC-ALL", new BigDecimal("6000000000.00"), T0.plusSeconds(10), "VND", Direction.OUT);
        state.recordTransaction(outTx.direction(), outTx.amount(), outTx.timestamp());

        List<AlertEvent> alerts = engine.evaluate(outTx, state, "BATCH-2026");

        assertThat(alerts).hasSize(4);
        assertThat(alerts).extracting(AlertEvent::getRuleCode).containsExactlyInAnyOrder(
                RuleCode.SINGLE_LIMIT,
                RuleCode.SLIDING_LIMIT,
                RuleCode.CUMULATIVE_LIMIT,
                RuleCode.MULE_ACCOUNT
        );
        assertThat(alerts).allSatisfy(a -> assertThat(a.getBatchName()).isEqualTo("BATCH-2026"));
    }

    @Test
    void evaluate_disabledRuleOrMissingConfig_isSkippedCleanly() {
        when(cache.getConfig(RuleCode.SINGLE_LIMIT)).thenReturn(Optional.of(config(RuleCode.SINGLE_LIMIT, "1000000000.00", false)));
        when(cache.getConfig(RuleCode.SLIDING_LIMIT)).thenReturn(Optional.empty());

        AccountState state = new AccountState("ACC-SKIP", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-1", "ACC-SKIP", new BigDecimal("2000000000.00"), T0, "VND", Direction.OUT);
        state.recordTransaction(tx.direction(), tx.amount(), tx.timestamp());

        List<AlertEvent> alerts = engine.evaluate(tx, state, "BATCH-1");
        assertThat(alerts).isEmpty();
    }

    @Test
    void evaluate_ocpExtensibility_supportsAdditionalCustomAuditRuleWithoutModifyingEngine() {
        AuditRule customRule = new AuditRule() {
            @Override
            public RuleCode getRuleCode() {
                return RuleCode.SINGLE_LIMIT;
            }

            @Override
            public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config) {
                return Optional.of(AlertEvent.builder()
                        .transactionId(event.transactionId())
                        .accountId(event.accountId())
                        .ruleCode(RuleCode.SINGLE_LIMIT)
                        .violatedAmount(event.amount())
                        .thresholdAmount(config.getThresholdAmount())
                        .description("Custom OCP rule fired")
                        .status("OPEN")
                        .eventTimestamp(event.timestamp())
                        .createdAt(T0)
                        .build());
            }
        };

        RuleEngine customEngine = new RuleEngine(List.of(customRule), cache);
        AccountState state = new AccountState("ACC-OCP", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-OCP", "ACC-OCP", new BigDecimal("100.00"), T0, "VND", Direction.OUT);

        List<AlertEvent> alerts = customEngine.evaluate(tx, state, "BATCH-OCP");
        assertThat(alerts).hasSize(1);
        assertThat(alerts.getFirst().getDescription()).isEqualTo("Custom OCP rule fired");
        assertThat(alerts.getFirst().getBatchName()).isEqualTo("BATCH-OCP");
    }

    @Test
    void evaluate_invalidArguments_throwIllegalArgumentException() {
        AccountState state = new AccountState("ACC-1", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("100.00"), T0, "VND", Direction.OUT);

        assertThatThrownBy(() -> engine.evaluate(null, state, "BATCH-1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> engine.evaluate(tx, null, "BATCH-1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> engine.evaluate(tx, state, "  "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RuleEngine(null, cache))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RuleEngine(List.of(), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private LimitConfig config(RuleCode code, String threshold, boolean enabled) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(enabled)
                .updatedAt(T0)
                .build();
    }
}
