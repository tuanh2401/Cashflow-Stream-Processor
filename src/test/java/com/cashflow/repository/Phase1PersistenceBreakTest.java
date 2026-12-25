package com.cashflow.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.config.LimitConfigInitializer;
import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.AuditLog;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ParameterizedPreparedStatementSetter;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.annotation.Transactional;

@ExtendWith(MockitoExtension.class)
class Phase1PersistenceBreakTest {

    @Mock
    private JdbcTemplate jdbcTemplate;

    @Mock
    private LimitConfigRepository limitConfigRepository;

    @Test
    void batchInsert_onlyNullElements_skipsJdbcUpdate() {
        AlertEventBatchRepository repository = new AlertEventBatchRepository(jdbcTemplate, 1000);

        int inserted = repository.batchInsert(Arrays.asList(null, null));

        assertThat(inserted).isZero();
        verify(jdbcTemplate, never()).batchUpdate(
                any(String.class),
                any(List.class),
                any(Integer.class),
                any(ParameterizedPreparedStatementSetter.class)
        );
    }

    @Test
    void batchInsert_blankStatusAndNullCreatedAt_bindsSafeDefaults() throws Exception {
        AlertEventBatchRepository repository = new AlertEventBatchRepository(jdbcTemplate, 1000);
        LocalDateTime eventTime = LocalDateTime.of(2026, 12, 15, 8, 30, 0);
        AlertEvent alert = AlertEvent.builder()
                .batchName("BATCH-01")
                .transactionId("TXN-999")
                .accountId("ACC-999")
                .ruleCode(RuleCode.MULE_ACCOUNT)
                .violatedAmount(new BigDecimal("5000000000.00"))
                .thresholdAmount(new BigDecimal("5000000000.00"))
                .description(null)
                .status("   ")
                .eventTimestamp(eventTime)
                .createdAt(null)
                .build();

        when(jdbcTemplate.batchUpdate(
                eq(AlertEventBatchRepository.INSERT_SQL),
                eq(List.of(alert)),
                eq(1000),
                any(ParameterizedPreparedStatementSetter.class)
        )).thenReturn(new int[][]{{-2}});

        int inserted = repository.batchInsert(List.of(alert));
        assertThat(inserted).isEqualTo(1);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ParameterizedPreparedStatementSetter<AlertEvent>> captor =
                ArgumentCaptor.forClass(ParameterizedPreparedStatementSetter.class);
        verify(jdbcTemplate).batchUpdate(
                eq(AlertEventBatchRepository.INSERT_SQL),
                eq(List.of(alert)),
                eq(1000),
                captor.capture()
        );

        PreparedStatement ps = mock(PreparedStatement.class);
        captor.getValue().setValues(ps, alert);

        verify(ps).setString(8, "OPEN");
        verify(ps).setTimestamp(eq(10), any(Timestamp.class));
    }

    @Test
    void batchInsert_malformedAlertMissingRequiredFields_isRejectedCleanly() {
        AlertEventBatchRepository repository = new AlertEventBatchRepository(jdbcTemplate, 1000);
        AlertEvent missingRuleAndTime = AlertEvent.builder()
                .batchName("BATCH-01")
                .transactionId("TXN-BAD")
                .accountId("ACC-BAD")
                .ruleCode(null)
                .eventTimestamp(null)
                .build();

        assertThatThrownBy(() -> repository.batchInsert(List.of(missingRuleAndTime)))
                .isInstanceOf(IllegalArgumentException.class);

        verify(jdbcTemplate, never()).batchUpdate(
                any(String.class),
                any(List.class),
                any(Integer.class),
                any(ParameterizedPreparedStatementSetter.class)
        );
    }

    @Test
    void batchInsert_sqlServerFailure_propagatesExceptionWithoutSwallowing() {
        AlertEventBatchRepository repository = new AlertEventBatchRepository(jdbcTemplate, 1000);
        LocalDateTime now = LocalDateTime.of(2026, 12, 15, 8, 5, 0);
        AlertEvent alert = AlertEvent.builder()
                .batchName("BATCH-01")
                .transactionId("TXN-ERR")
                .accountId("ACC-ERR")
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .violatedAmount(new BigDecimal("2000000000.00"))
                .thresholdAmount(new BigDecimal("1000000000.00"))
                .status("OPEN")
                .eventTimestamp(now)
                .createdAt(now)
                .build();

        when(jdbcTemplate.batchUpdate(
                eq(AlertEventBatchRepository.INSERT_SQL),
                eq(List.of(alert)),
                eq(1000),
                any(ParameterizedPreparedStatementSetter.class)
        )).thenThrow(new DataAccessResourceFailureException("SQL Server connection reset"));

        assertThatThrownBy(() -> repository.batchInsert(List.of(alert)))
                .isInstanceOf(DataAccessResourceFailureException.class);
    }

    @Test
    void constructor_nullJdbcTemplate_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new AlertEventBatchRepository(null, 1000))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void limitConfigInitializer_databaseError_failsFast() {
        when(limitConfigRepository.count())
                .thenThrow(new DataAccessResourceFailureException("DB down"));
        LimitConfigInitializer initializer =
                new LimitConfigInitializer(limitConfigRepository, 60L, new BigDecimal("0.90"));

        assertThatThrownBy(() -> initializer.run(null))
                .isInstanceOf(DataAccessResourceFailureException.class);
    }

    @Test
    void jpaEntities_doNotUseLombokDataAndUseBigDecimalForMoney() throws NoSuchMethodException {
        for (Class<?> entityClass : List.of(LimitConfig.class, AlertEvent.class, AuditLog.class)) {
            assertThat(entityClass.getMethod("equals", Object.class).getDeclaringClass())
                    .as("%s must not override equals (no @Data on @Entity)", entityClass.getSimpleName())
                    .isEqualTo(Object.class);
            assertThat(entityClass.getMethod("hashCode").getDeclaringClass())
                    .as("%s must not override hashCode (no @Data on @Entity)", entityClass.getSimpleName())
                    .isEqualTo(Object.class);

            for (Field field : entityClass.getDeclaredFields()) {
                assertThat(field.getType())
                        .as("Field %s.%s must not be float/double", entityClass.getSimpleName(), field.getName())
                        .isNotIn(float.class, Float.class, double.class, Double.class);
            }
        }
    }

    @Test
    void schemaSql_executedBySpringScriptUtils_producesBalancedCompleteStatements() throws Exception {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.getUpdateCount()).thenReturn(-1);

        ScriptUtils.executeSqlScript(connection, new ClassPathResource("schema.sql"));

        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        verify(statement, org.mockito.Mockito.atLeastOnce()).execute(sqlCaptor.capture());

        List<String> statements = sqlCaptor.getAllValues();
        assertThat(statements).hasSize(7);
        assertThat(statements).allSatisfy(stmt -> {
            String trimmed = stmt.trim();
            assertThat(trimmed).startsWith("IF ");
            assertThat(trimmed).contains("BEGIN");
            assertThat(trimmed).endsWith("END");
        });
    }

    @Test
    void batchInsert_isAnnotatedWithTransactional() throws NoSuchMethodException {
        Method method = AlertEventBatchRepository.class.getMethod("batchInsert", List.class);
        assertThat(method.isAnnotationPresent(Transactional.class))
                .as("AlertEventBatchRepository.batchInsert must be @Transactional for multi-chunk atomicity")
                .isTrue();
    }
}
