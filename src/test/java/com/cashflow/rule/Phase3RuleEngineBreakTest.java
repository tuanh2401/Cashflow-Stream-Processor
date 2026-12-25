package com.cashflow.rule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.cashflow.config.RuleConfigCache;
import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.Direction;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.repository.LimitConfigRepository;
import com.cashflow.state.AccountState;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class Phase3RuleEngineBreakTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 10, 0);

    @Test
    void bigDecimalScaleMismatch_equalValuesWithDifferentScales_doNotFalseTrigger() {
        SingleLimitRule singleRule = new SingleLimitRule();
        LimitConfig scale0Config = config(RuleCode.SINGLE_LIMIT, "1000000000", true);
        TransactionEvent scale2Tx = new TransactionEvent("TXN-SCALE", "ACC-1", new BigDecimal("1000000000.00"), T0, "VND", Direction.OUT);
        AccountState state = new AccountState("ACC-1", 60, 1000);

        assertThat(singleRule.evaluate(scale2Tx, state, scale0Config)).isEmpty();
    }

    @Test
    void muleAccountRule_repeatingDecimalAndOver100PercentRatio_neverThrowsArithmeticException() {
        MuleAccountRule rule = new MuleAccountRule(new BigDecimal("0.90"));
        LimitConfig cfg = config(RuleCode.MULE_ACCOUNT, "5000000000.00", true);

        // Prime divisor 7 => non-terminating decimal ratio 6,300,000,000.01 / 7,000,000,000
        AccountState state1 = new AccountState("ACC-PRIME", 60, 1000);
        state1.recordTransaction(Direction.IN, new BigDecimal("7000000000.00"), T0);
        TransactionEvent tx1 = new TransactionEvent("TXN-P", "ACC-PRIME", new BigDecimal("6300000000.01"), T0.plusSeconds(5), "VND", Direction.OUT);
        state1.recordTransaction(tx1.direction(), tx1.amount(), tx1.timestamp());
        Optional<AlertEvent> alert1 = rule.evaluate(tx1, state1, cfg);
        assertThat(alert1).isPresent();
        assertThat(alert1.get().getDescription()).contains("90.00%");

        // OUT > IN (200% ratio)
        AccountState state2 = new AccountState("ACC-200PCT", 60, 1000);
        state2.recordTransaction(Direction.IN, new BigDecimal("5000000000.00"), T0);
        TransactionEvent tx2 = new TransactionEvent("TXN-200", "ACC-200PCT", new BigDecimal("10000000000.00"), T0.plusSeconds(5), "VND", Direction.OUT);
        state2.recordTransaction(tx2.direction(), tx2.amount(), tx2.timestamp());
        Optional<AlertEvent> alert2 = rule.evaluate(tx2, state2, cfg);
        assertThat(alert2).isPresent();
        assertThat(alert2.get().getDescription()).contains("200.00%");
    }

    @Test
    void slidingLimitRule_withOutOfOrderEvents_triggersExactlyWhenActiveWindowExceedsThreshold() {
        SlidingLimitRule rule = new SlidingLimitRule();
        LimitConfig cfg = config(RuleCode.SLIDING_LIMIT, "800000000.00", true);
        AccountState state = new AccountState("ACC-OOO", 60, 1000);

        TransactionEvent t40 = new TransactionEvent("TXN-1", "ACC-OOO", new BigDecimal("450000000.00"), T0.plusSeconds(40), "VND", Direction.OUT);
        state.recordTransaction(t40.direction(), t40.amount(), t40.timestamp());
        assertThat(rule.evaluate(t40, state, cfg)).isEmpty();

        TransactionEvent t20 = new TransactionEvent("TXN-2", "ACC-OOO", new BigDecimal("300000000.00"), T0.plusSeconds(20), "VND", Direction.OUT);
        state.recordTransaction(t20.direction(), t20.amount(), t20.timestamp());
        assertThat(rule.evaluate(t20, state, cfg)).isEmpty(); // 750M <= 800M

        // t+85s evicts t+20s (300M), keeps t+40s (450M) + t+85s (400M) = 850M > 800M => TRIGGER
        TransactionEvent t85 = new TransactionEvent("TXN-3", "ACC-OOO", new BigDecimal("400000000.00"), T0.plusSeconds(85), "VND", Direction.OUT);
        state.recordTransaction(t85.direction(), t85.amount(), t85.timestamp());
        Optional<AlertEvent> alert = rule.evaluate(t85, state, cfg);
        assertThat(alert).isPresent();
        assertThat(alert.get().getViolatedAmount()).isEqualByComparingTo("850000000.00");

        // Follow-up tx must NOT alert again
        TransactionEvent t90 = new TransactionEvent("TXN-4", "ACC-OOO", new BigDecimal("500000000.00"), T0.plusSeconds(90), "VND", Direction.OUT);
        state.recordTransaction(t90.direction(), t90.amount(), t90.timestamp());
        assertThat(rule.evaluate(t90, state, cfg)).isEmpty();
    }

    @Test
    void dynamicThresholdReload_changesRuleBehaviorWithoutRestartOrCodeChange() {
        LimitConfigRepository repo = mock(LimitConfigRepository.class);
        when(repo.findAll())
                .thenReturn(List.of(config(RuleCode.SINGLE_LIMIT, "1000000000.00", true)))
                .thenReturn(List.of(config(RuleCode.SINGLE_LIMIT, "500000000.00", true)));

        RuleConfigCache cache = new RuleConfigCache(repo);
        cache.reload();
        RuleEngine engine = new RuleEngine(List.of(new SingleLimitRule()), cache);

        AccountState state = new AccountState("ACC-DYN", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-600M", "ACC-DYN", new BigDecimal("600000000.00"), T0, "VND", Direction.OUT);

        assertThat(engine.evaluate(tx, state, "BATCH-1")).isEmpty();

        cache.reload();
        List<AlertEvent> alerts = engine.evaluate(tx, state, "BATCH-2");
        assertThat(alerts).hasSize(1);
        assertThat(alerts.getFirst().getThresholdAmount()).isEqualByComparingTo("500000000.00");
        assertThat(alerts.getFirst().getBatchName()).isEqualTo("BATCH-2");
    }

    @Test
    void oncePerShiftRules_eightThreadsRacingSameAccountState_emitStrictlyOneAlertPerRule() throws Exception {
        AccountState state = new AccountState("ACC-RACE", 60, 1000);
        state.recordTransaction(Direction.IN, new BigDecimal("6000000000.00"), T0);
        TransactionEvent tx = new TransactionEvent("TXN-RACE", "ACC-RACE", new BigDecimal("6000000000.00"), T0.plusSeconds(5), "VND", Direction.OUT);
        state.recordTransaction(tx.direction(), tx.amount(), tx.timestamp());

        RuleConfigCache cache = mock(RuleConfigCache.class);
        when(cache.getConfig(RuleCode.SLIDING_LIMIT)).thenReturn(Optional.of(config(RuleCode.SLIDING_LIMIT, "800000000.00", true)));
        when(cache.getConfig(RuleCode.CUMULATIVE_LIMIT)).thenReturn(Optional.of(config(RuleCode.CUMULATIVE_LIMIT, "5000000000.00", true)));
        when(cache.getConfig(RuleCode.MULE_ACCOUNT)).thenReturn(Optional.of(config(RuleCode.MULE_ACCOUNT, "5000000000.00", true)));

        RuleEngine engine = new RuleEngine(
                List.of(new SlidingLimitRule(), new CumulativeLimitRule(), new MuleAccountRule(new BigDecimal("0.90"))),
                cache
        );

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger totalAlerts = new AtomicInteger(0);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        go.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    totalAlerts.addAndGet(engine.evaluate(tx, state, "BATCH-RACE").size());
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        // 3 once-per-shift rules => strictly 3 alerts total across all 8 racing threads
        assertThat(totalAlerts.get()).isEqualTo(3);
    }

    @Test
    void ruleEngine_nullRuleElementNullRuleCodeAndInvalidThresholds_areSafelyIgnored() {
        RuleConfigCache cache = mock(RuleConfigCache.class);
        when(cache.getConfig(RuleCode.SINGLE_LIMIT)).thenReturn(Optional.of(config(RuleCode.SINGLE_LIMIT, "0.00", true)));
        when(cache.getConfig(RuleCode.SLIDING_LIMIT)).thenReturn(Optional.of(
                LimitConfig.builder().ruleCode(RuleCode.SLIDING_LIMIT).thresholdAmount(null).enabled(true).updatedAt(T0).build()
        ));

        AuditRule nullCodeRule = new AuditRule() {
            @Override
            public RuleCode getRuleCode() {
                return null;
            }

            @Override
            public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config) {
                throw new AssertionError("Rule with null RuleCode must never be evaluated");
            }
        };

        RuleEngine engine = new RuleEngine(
                Arrays.asList(null, nullCodeRule, new SingleLimitRule(), new SlidingLimitRule()),
                cache
        );

        AccountState state = new AccountState("ACC-DEF", 60, 1000);
        TransactionEvent tx = new TransactionEvent("TXN-DEF", "ACC-DEF", new BigDecimal("5000000000.00"), T0, "VND", Direction.OUT);
        state.recordTransaction(tx.direction(), tx.amount(), tx.timestamp());

        assertThat(engine.evaluate(tx, state, "BATCH-DEF")).isEmpty();
    }

    @Test
    void dirtyEventMissingRequiredAlertFields_returnsEmptyAndDoesNotPoisonAccountState() {
        AccountState state = new AccountState("ACC-DIRTY", 60, 1000);
        state.recordTransaction(Direction.IN, new BigDecimal("6000000000.00"), T0);
        state.recordTransaction(Direction.OUT, new BigDecimal("6000000000.00"), T0.plusSeconds(5));

        List<TransactionEvent> dirtyEvents = List.of(
                new TransactionEvent("  ", "ACC-DIRTY", new BigDecimal("6000000000.00"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-1", "   ", new BigDecimal("6000000000.00"), T0, "VND", Direction.OUT),
                new TransactionEvent("TXN-2", "ACC-DIRTY", new BigDecimal("6000000000.00"), null, "VND", Direction.OUT)
        );

        LimitConfig singleCfg = config(RuleCode.SINGLE_LIMIT, "1000000000.00", true);
        LimitConfig slidingCfg = config(RuleCode.SLIDING_LIMIT, "800000000.00", true);
        LimitConfig cumulativeCfg = config(RuleCode.CUMULATIVE_LIMIT, "5000000000.00", true);
        LimitConfig muleCfg = config(RuleCode.MULE_ACCOUNT, "5000000000.00", true);

        for (TransactionEvent dirty : dirtyEvents) {
            assertThat(new SingleLimitRule().evaluate(dirty, state, singleCfg)).isEmpty();
            assertThat(new SlidingLimitRule().evaluate(dirty, state, slidingCfg)).isEmpty();
            assertThat(new CumulativeLimitRule().evaluate(dirty, state, cumulativeCfg)).isEmpty();
            assertThat(new MuleAccountRule(new BigDecimal("0.90")).evaluate(dirty, state, muleCfg)).isEmpty();
        }

        assertThat(state.hasTriggered(RuleCode.SLIDING_LIMIT)).isFalse();
        assertThat(state.hasTriggered(RuleCode.CUMULATIVE_LIMIT)).isFalse();
        assertThat(state.hasTriggered(RuleCode.MULE_ACCOUNT)).isFalse();
    }

    @Test
    void extremeBigDecimalAndVerboseCustomRule_descriptionsAreCappedAt500CharsForSqlServer() {
        BigDecimal hugeAmount = new BigDecimal("1E+500");
        AccountState state = new AccountState("ACC-HUGE", 60, 1000);
        state.recordTransaction(Direction.IN, hugeAmount, T0);
        TransactionEvent hugeTx = new TransactionEvent("TXN-HUGE", "ACC-HUGE", hugeAmount, T0.plusSeconds(5), "VND", Direction.OUT);
        state.recordTransaction(hugeTx.direction(), hugeTx.amount(), hugeTx.timestamp());

        RuleConfigCache cache = mock(RuleConfigCache.class);
        when(cache.getConfig(RuleCode.SINGLE_LIMIT)).thenReturn(Optional.of(config(RuleCode.SINGLE_LIMIT, "1000000000.00", true)));
        when(cache.getConfig(RuleCode.SLIDING_LIMIT)).thenReturn(Optional.of(config(RuleCode.SLIDING_LIMIT, "800000000.00", true)));
        when(cache.getConfig(RuleCode.CUMULATIVE_LIMIT)).thenReturn(Optional.of(config(RuleCode.CUMULATIVE_LIMIT, "5000000000.00", true)));
        when(cache.getConfig(RuleCode.MULE_ACCOUNT)).thenReturn(Optional.of(config(RuleCode.MULE_ACCOUNT, "5000000000.00", true)));

        AuditRule verboseCustomRule = new AuditRule() {
            @Override
            public RuleCode getRuleCode() {
                return RuleCode.SINGLE_LIMIT;
            }

            @Override
            public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState s, LimitConfig cfg) {
                return Optional.of(AlertEvent.builder()
                        .transactionId(event.transactionId())
                        .accountId(event.accountId())
                        .violatedAmount(event.amount())
                        .thresholdAmount(cfg.getThresholdAmount())
                        .description("X".repeat(650))
                        .status("OPEN")
                        .eventTimestamp(event.timestamp())
                        .createdAt(T0)
                        .build());
            }
        };

        AuditRule nullReturningRule = new AuditRule() {
            @Override
            public RuleCode getRuleCode() {
                return RuleCode.SINGLE_LIMIT;
            }

            @Override
            public Optional<AlertEvent> evaluate(TransactionEvent event, AccountState s, LimitConfig cfg) {
                return null;
            }
        };

        RuleEngine engine = new RuleEngine(
                List.of(new SingleLimitRule(), new SlidingLimitRule(), new CumulativeLimitRule(),
                        new MuleAccountRule(new BigDecimal("0.90")), verboseCustomRule, nullReturningRule),
                cache
        );

        List<AlertEvent> alerts = engine.evaluate(hugeTx, state, "BATCH-HUGE");
        assertThat(alerts).hasSize(5);
        assertThat(alerts).allSatisfy(alert -> {
            assertThat(alert.getDescription()).isNotNull();
            assertThat(alert.getDescription().length()).isLessThanOrEqualTo(500);
            assertThat(alert.getRuleCode()).isNotNull();
            assertThat(alert.getBatchName()).isEqualTo("BATCH-HUGE");
        });
    }

    @Test
    void muleAccountRule_concurrentInAndOutUpdatesKeepingRatioBelow90Percent_neverFalseTriggersOnTornRead() throws Exception {
        MuleAccountRule rule = new MuleAccountRule(new BigDecimal("0.90"));
        LimitConfig cfg = config(RuleCode.MULE_ACCOUNT, "5000000000.00", true);
        AccountState state = new AccountState("ACC-TORN", 60, 10_000);
        // Start at IN=10B, OUT=5B (50% ratio). Every step adds IN +10B THEN OUT +5B so true ratio stays strictly <= 50%!
        state.recordTransaction(Direction.IN, new BigDecimal("10000000000.00"), T0);
        state.recordTransaction(Direction.OUT, new BigDecimal("5000000000.00"), T0);

        TransactionEvent probeTx = new TransactionEvent("TXN-PROBE", "ACC-TORN", new BigDecimal("100.00"), T0, "VND", Direction.OUT);
        CountDownLatch ready = new CountDownLatch(3);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger falsePositives = new AtomicInteger(0);
        AtomicInteger reads = new AtomicInteger(0);
        var writerDone = new java.util.concurrent.atomic.AtomicBoolean(false);

        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            Future<?> writer = pool.submit(() -> {
                ready.countDown();
                try {
                    go.await(10, TimeUnit.SECONDS);
                    for (int i = 0; i < 2000; i++) {
                        state.recordTransaction(Direction.IN, new BigDecimal("10000000000.00"), T0.plusSeconds(i % 30));
                        state.recordTransaction(Direction.OUT, new BigDecimal("5000000000.00"), T0.plusSeconds(i % 30));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    writerDone.set(true);
                }
            });

            List<Future<?>> evaluators = new ArrayList<>();
            for (int r = 0; r < 2; r++) {
                evaluators.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        go.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    while (!writerDone.get() && !Thread.currentThread().isInterrupted()) {
                        reads.incrementAndGet();
                        if (rule.evaluate(probeTx, state, cfg).isPresent()) {
                            falsePositives.incrementAndGet();
                        }
                    }
                }));
            }

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            writer.get(15, TimeUnit.SECONDS);
            for (Future<?> f : evaluators) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(reads.get()).isGreaterThan(0);
        assertThat(falsePositives.get())
                .as("Atomic cumulative snapshot must prevent torn-read false positives when ratio never exceeds 50%")
                .isZero();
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
