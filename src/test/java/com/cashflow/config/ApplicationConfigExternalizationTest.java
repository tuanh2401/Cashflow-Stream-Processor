package com.cashflow.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.domain.Direction;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.messaging.TransactionKafkaProducer;
import com.cashflow.processor.BatchStateManager;
import com.cashflow.processor.TransactionProcessor;
import com.cashflow.processor.TransactionValidator;
import com.cashflow.repository.AlertEventBatchRepository;
import com.cashflow.repository.AuditLogRepository;
import com.cashflow.repository.LimitConfigRepository;
import com.cashflow.rule.MuleAccountRule;
import com.cashflow.rule.RuleEngine;
import com.cashflow.rule.SingleLimitRule;
import com.cashflow.state.BoundedAccountStateStore;
import com.cashflow.state.BoundedIdempotencyStore;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;

class ApplicationConfigExternalizationTest {

    @Test
    void applicationYaml_externalizesDatabaseHostInstanceNameAndRetryAndRuleProperties() throws IOException {
        ClassPathResource yaml = new ClassPathResource("application.yml");
        String raw = yaml.getContentAsString(StandardCharsets.UTF_8);

        assertThat(raw)
                .contains("${DB_HOST:localhost}")
                .contains("${DB_INSTANCE:SQL2025}")
                .contains("${DB_NAME:cashflow_db}")
                .contains("mule-ratio-threshold")
                .contains("db-insert-max-retries")
                .contains("db-retry-backoff-ms");

        List<PropertySource<?>> sources = new YamlPropertySourceLoader().load("application", yaml);
        assertThat(sources).isNotEmpty();
        PropertySource<?> primary = sources.getFirst();

        assertThat(primary.getProperty("cashflow.kafka.retry.backoff-ms")).isEqualTo(1000);
        assertThat(primary.getProperty("cashflow.kafka.retry.max-attempts")).isEqualTo(2);
        // Quoted in YAML to prevent IEEE-754 Double precision loss before BigDecimal binding
        assertThat(primary.getProperty("cashflow.audit.mule-ratio-threshold")).isEqualTo("0.90");
        assertThat(primary.getProperty("cashflow.audit.db-insert-max-retries")).isEqualTo(2);
        assertThat(primary.getProperty("cashflow.audit.db-retry-backoff-ms")).isEqualTo(25);

        // Verify Spring placeholder resolution works with defaults (isolated from host OS env & JVM system props) and custom overrides
        new ApplicationContextRunner()
                .withInitializer(ctx -> {
                    ctx.getEnvironment().getPropertySources().remove("systemEnvironment");
                    ctx.getEnvironment().getPropertySources().remove("systemProperties");
                    ctx.getEnvironment().getPropertySources().addLast(primary);
                })
                .run(ctx -> assertThat(ctx.getEnvironment().getProperty("spring.datasource.url"))
                        .contains("jdbc:sqlserver://localhost;instanceName=SQL2025;databaseName=cashflow_db;"));

        new ApplicationContextRunner()
                .withInitializer(ctx -> {
                    ctx.getEnvironment().getPropertySources().remove("systemEnvironment");
                    ctx.getEnvironment().getPropertySources().remove("systemProperties");
                    ctx.getEnvironment().getPropertySources().addLast(primary);
                })
                .withPropertyValues("DB_HOST=db.internal", "DB_INSTANCE=BANKPROD", "DB_NAME=aml_prod_db")
                .run(ctx -> assertThat(ctx.getEnvironment().getProperty("spring.datasource.url"))
                        .contains("jdbc:sqlserver://db.internal;instanceName=BANKPROD;databaseName=aml_prod_db;"));
    }

    @Test
    void realApplicationYaml_bindsAllValueInjectedBeansEndToEnd() throws IOException {
        List<PropertySource<?>> sources = new YamlPropertySourceLoader()
                .load("application", new ClassPathResource("application.yml"));
        PropertySource<?> primary = sources.getFirst();

        new ApplicationContextRunner()
                .withInitializer(ctx -> {
                    ctx.getEnvironment().getPropertySources().remove("systemEnvironment");
                    ctx.getEnvironment().getPropertySources().remove("systemProperties");
                    ctx.getEnvironment().getPropertySources().addLast(primary);
                })
                .withBean(PropertySourcesPlaceholderConfigurer.class, PropertySourcesPlaceholderConfigurer::new)
                .withBean(AuditLogRepository.class, () -> mock(AuditLogRepository.class))
                .withBean(LimitConfigRepository.class, () -> mock(LimitConfigRepository.class))
                .withBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class))
                .withBean(KafkaProperties.class, KafkaProperties::new)
                .withBean(BatchStateManager.class)
                .withBean(RuleConfigCache.class)
                .withBean(SingleLimitRule.class)
                .withBean(MuleAccountRule.class)
                .withBean(RuleEngine.class)
                .withBean(BoundedIdempotencyStore.class)
                .withBean(BoundedAccountStateStore.class)
                .withBean(TransactionValidator.class)
                .withBean(AlertEventBatchRepository.class)
                .withBean(KafkaConfig.class)
                .withBean(LimitConfigInitializer.class)
                .withBean(TransactionKafkaProducer.class)
                .withBean(TransactionProcessor.class)
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx.getBean(KafkaConfig.class).getRetryBackoffMs()).isEqualTo(1000L);
                    assertThat(ctx.getBean(KafkaConfig.class).getRetryMaxAttempts()).isEqualTo(2L);
                    assertThat(ctx.getBean(MuleAccountRule.class).getRatioThreshold()).isEqualByComparingTo("0.90");
                    assertThat(ctx.getBean(BoundedIdempotencyStore.class).getMaxSize()).isEqualTo(1_200_000);
                    assertThat(ctx.getBean(BoundedAccountStateStore.class).getMaxAccounts()).isEqualTo(500_000);
                    assertThat(ctx.getBean(TransactionValidator.class).getWindowStart().toString()).isEqualTo("08:00");
                    assertThat(ctx.getBean(TransactionProcessor.class)).isNotNull();
                    assertThat(ctx.getBean(TransactionKafkaProducer.class)).isNotNull();
                    assertThat(ctx.getBean(AlertEventBatchRepository.class)).isNotNull();
                });
    }

    @Test
    void springBinding_bindsExternalizedPropertiesIntoKafkaConfigMuleRuleAndTransactionProcessor() {
        AuditLogRepository auditLogRepository = mock(AuditLogRepository.class);
        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        when(alertRepo.batchInsert(anyList())).thenThrow(new RuntimeException("Transient SQL timeout"));

        RuleConfigCache configCache = mock(RuleConfigCache.class);
        when(configCache.getConfig(RuleCode.SINGLE_LIMIT)).thenReturn(Optional.of(
                LimitConfig.builder()
                        .ruleCode(RuleCode.SINGLE_LIMIT)
                        .thresholdAmount(new BigDecimal("1000000000.00"))
                        .enabled(true)
                        .updatedAt(LocalDateTime.now())
                        .build()
        ));

        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withPropertyValues(
                        "cashflow.kafka.topic.transactions=custom-tx",
                        "cashflow.kafka.topic.dlt=custom-tx.DLT",
                        "cashflow.kafka.topic.partitions=4",
                        "cashflow.kafka.topic.replicas=1",
                        "cashflow.kafka.retry.backoff-ms=250",
                        "cashflow.kafka.retry.max-attempts=5",
                        "cashflow.audit.window-start=08:00:00",
                        "cashflow.audit.window-end=09:00:00",
                        "cashflow.audit.sliding-window-seconds=90",
                        "cashflow.audit.mule-ratio-threshold=0.85",
                        "cashflow.audit.max-accounts=1000",
                        "cashflow.audit.max-sliding-entries-per-account=100",
                        "cashflow.audit.db-insert-max-retries=0",
                        "cashflow.audit.db-retry-backoff-ms=0"
                )
                .withBean(AuditLogRepository.class, () -> auditLogRepository)
                .withBean(AlertEventBatchRepository.class, () -> alertRepo)
                .withBean(LimitConfigRepository.class, () -> mock(LimitConfigRepository.class))
                .withBean(BatchStateManager.class)
                .withBean(BoundedIdempotencyStore.class, () -> new BoundedIdempotencyStore(1000))
                .withBean(BoundedAccountStateStore.class)
                .withBean(TransactionValidator.class)
                .withBean(RuleConfigCache.class, () -> configCache)
                .withBean(RuleEngine.class, () -> new RuleEngine(List.of(new SingleLimitRule()), configCache))
                .withBean(KafkaProperties.class, KafkaProperties::new)
                .withBean(KafkaConfig.class)
                .withBean(MuleAccountRule.class)
                .withBean(LimitConfigInitializer.class)
                .withBean(TransactionProcessor.class);

        runner.run(ctx -> {
            assertThat(ctx).hasNotFailed();

            KafkaConfig kafkaConfig = ctx.getBean(KafkaConfig.class);
            assertThat(kafkaConfig.getRetryBackoffMs()).isEqualTo(250L);
            assertThat(kafkaConfig.getRetryMaxAttempts()).isEqualTo(5L);

            MuleAccountRule muleRule = ctx.getBean(MuleAccountRule.class);
            assertThat(muleRule.getRatioThreshold()).isEqualByComparingTo("0.85");

            // Verify TransactionProcessor bound db-insert-max-retries=0 => exactly 1 attempt (not hardcoded 3)
            BatchStateManager bsm = ctx.getBean(BatchStateManager.class);
            TransactionProcessor processor = ctx.getBean(TransactionProcessor.class);
            bsm.tryStartBatch("CFG-TEST", 1);

            TransactionEvent tx = new TransactionEvent(
                    "TXN-CFG-1", "ACC-CFG", new BigDecimal("2000000000.00"),
                    LocalDateTime.of(2026, 12, 15, 8, 10, 0), "VND", Direction.OUT
            );
            assertThatThrownBy(() -> processor.processBatch(List.of(tx)))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Transient SQL timeout");

            verify(alertRepo, times(1)).batchInsert(anyList());
        });
    }

    @Test
    void springBinding_missingRequiredMuleRatioConfig_failsFastWithoutHiddenJavaFallback() {
        new ApplicationContextRunner()
                .withBean(MuleAccountRule.class)
                .run(ctx -> assertThat(ctx).hasFailed());
    }

    @Test
    void springBinding_missingKafkaRetryOrDbRetryConfig_failsFastWithoutHiddenJavaFallback() {
        new ApplicationContextRunner()
                .withPropertyValues(
                        "cashflow.kafka.topic.transactions=tx",
                        "cashflow.kafka.topic.dlt=tx.DLT",
                        "cashflow.kafka.topic.partitions=4",
                        "cashflow.kafka.topic.replicas=1"
                        // intentionally missing cashflow.kafka.retry.*
                )
                .withBean(KafkaProperties.class, KafkaProperties::new)
                .withBean(KafkaConfig.class)
                .run(ctx -> assertThat(ctx).hasFailed());

        new ApplicationContextRunner()
                .withPropertyValues(
                        "cashflow.audit.window-start=08:00:00",
                        "cashflow.audit.window-end=09:00:00",
                        "cashflow.audit.sliding-window-seconds=60",
                        "cashflow.audit.max-accounts=1000",
                        "cashflow.audit.max-sliding-entries-per-account=100"
                        // intentionally missing cashflow.audit.db-insert-max-retries & db-retry-backoff-ms
                )
                .withBean(PropertySourcesPlaceholderConfigurer.class, PropertySourcesPlaceholderConfigurer::new)
                .withBean(AuditLogRepository.class, () -> mock(AuditLogRepository.class))
                .withBean(AlertEventBatchRepository.class, () -> mock(AlertEventBatchRepository.class))
                .withBean(BatchStateManager.class)
                .withBean(BoundedIdempotencyStore.class, () -> new BoundedIdempotencyStore(1000))
                .withBean(BoundedAccountStateStore.class)
                .withBean(TransactionValidator.class)
                .withBean(RuleConfigCache.class, () -> mock(RuleConfigCache.class))
                .withBean(RuleEngine.class, () -> new RuleEngine(List.of(), mock(RuleConfigCache.class)))
                .withBean(TransactionProcessor.class)
                .run(ctx -> assertThat(ctx).hasFailed());
    }

    @Test
    void springBinding_missingTopicAlertBatchSizeOrIdempotencyMaxSize_failsFastWithoutHiddenJavaFallback() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> mockKafkaTemplate = mock(KafkaTemplate.class);
        new ApplicationContextRunner()
                .withBean(PropertySourcesPlaceholderConfigurer.class, PropertySourcesPlaceholderConfigurer::new)
                .withBean(KafkaTemplate.class, () -> mockKafkaTemplate)
                .withBean(TransactionKafkaProducer.class)
                .run(ctx -> assertThat(ctx).hasFailed());

        new ApplicationContextRunner()
                .withBean(PropertySourcesPlaceholderConfigurer.class, PropertySourcesPlaceholderConfigurer::new)
                .withBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class))
                .withBean(AlertEventBatchRepository.class)
                .run(ctx -> assertThat(ctx).hasFailed());

        new ApplicationContextRunner()
                .withBean(PropertySourcesPlaceholderConfigurer.class, PropertySourcesPlaceholderConfigurer::new)
                .withBean(BoundedIdempotencyStore.class)
                .run(ctx -> assertThat(ctx).hasFailed());

        new ApplicationContextRunner()
                .withBean(PropertySourcesPlaceholderConfigurer.class, PropertySourcesPlaceholderConfigurer::new)
                .withBean(BoundedAccountStateStore.class)
                .run(ctx -> assertThat(ctx).hasFailed());

        new ApplicationContextRunner()
                .withBean(PropertySourcesPlaceholderConfigurer.class, PropertySourcesPlaceholderConfigurer::new)
                .withBean(TransactionValidator.class)
                .run(ctx -> assertThat(ctx).hasFailed());
    }
}
