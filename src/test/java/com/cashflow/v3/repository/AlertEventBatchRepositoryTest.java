package com.cashflow.v3.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.v3.domain.AlertEvent;
import com.cashflow.v3.domain.RuleCode;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ParameterizedPreparedStatementSetter;

@ExtendWith(MockitoExtension.class)
class AlertEventBatchRepositoryTest {

    @Mock
    private JdbcTemplate jdbcTemplate;

    private AlertEventBatchRepository repository;

    @BeforeEach
    void setUp() {
        repository = new AlertEventBatchRepository(jdbcTemplate, 500);
    }

    @Test
    void batchInsert_validAlerts_executesJdbcBatchUpdateAndBindsAllParameters() throws Exception {
        LocalDateTime eventTime = LocalDateTime.of(2026, 12, 15, 8, 15, 30);
        LocalDateTime createdAt = LocalDateTime.of(2026, 12, 15, 8, 15, 31);
        AlertEvent alert = AlertEvent.builder()
                .batchName("BATCH-01")
                .transactionId("TXN-001")
                .accountId("ACC-001")
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .violatedAmount(new BigDecimal("1500000000.00"))
                .thresholdAmount(new BigDecimal("1000000000.00"))
                .description("Single tx exceeded 1B")
                .status("OPEN")
                .eventTimestamp(eventTime)
                .createdAt(createdAt)
                .build();

        when(jdbcTemplate.batchUpdate(
                eq(AlertEventBatchRepository.INSERT_SQL),
                eq(List.of(alert)),
                eq(500),
                any(ParameterizedPreparedStatementSetter.class)
        )).thenReturn(new int[][]{{1}});

        int inserted = repository.batchInsert(List.of(alert));

        assertThat(inserted).isEqualTo(1);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ParameterizedPreparedStatementSetter<AlertEvent>> setterCaptor =
                ArgumentCaptor.forClass(ParameterizedPreparedStatementSetter.class);
        verify(jdbcTemplate).batchUpdate(
                eq(AlertEventBatchRepository.INSERT_SQL),
                eq(List.of(alert)),
                eq(500),
                setterCaptor.capture()
        );

        PreparedStatement ps = mock(PreparedStatement.class);
        setterCaptor.getValue().setValues(ps, alert);

        verify(ps).setString(1, "BATCH-01");
        verify(ps).setString(2, "TXN-001");
        verify(ps).setString(3, "ACC-001");
        verify(ps).setString(4, "SINGLE_LIMIT");
        verify(ps).setBigDecimal(5, new BigDecimal("1500000000.00"));
        verify(ps).setBigDecimal(6, new BigDecimal("1000000000.00"));
        verify(ps).setString(7, "Single tx exceeded 1B");
        verify(ps).setString(8, "OPEN");
        verify(ps).setTimestamp(9, Timestamp.valueOf(eventTime));
        verify(ps).setTimestamp(10, Timestamp.valueOf(createdAt));
    }

    @Test
    void batchInsert_emptyOrNullList_skipsJdbcCallAndReturnsZero() {
        assertThat(repository.batchInsert(Collections.emptyList())).isZero();
        assertThat(repository.batchInsert(null)).isZero();

        verify(jdbcTemplate, never()).batchUpdate(
                any(String.class),
                any(List.class),
                any(Integer.class),
                any(ParameterizedPreparedStatementSetter.class)
        );
    }

    @Test
    void batchInsert_listContainingNullElement_filtersNullAndInsertsValidOnly() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 15, 8, 20, 0);
        AlertEvent valid = AlertEvent.builder()
                .batchName("BATCH-01")
                .transactionId("TXN-002")
                .accountId("ACC-002")
                .ruleCode(RuleCode.SLIDING_LIMIT)
                .violatedAmount(new BigDecimal("900000000.00"))
                .thresholdAmount(new BigDecimal("800000000.00"))
                .status("OPEN")
                .eventTimestamp(now)
                .createdAt(now)
                .build();

        when(jdbcTemplate.batchUpdate(
                eq(AlertEventBatchRepository.INSERT_SQL),
                eq(List.of(valid)),
                eq(500),
                any(ParameterizedPreparedStatementSetter.class)
        )).thenReturn(new int[][]{{1}});

        int inserted = repository.batchInsert(Arrays.asList(null, valid, null));

        assertThat(inserted).isEqualTo(1);
    }

    @Test
    void constructor_nonPositiveBatchSize_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new AlertEventBatchRepository(jdbcTemplate, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AlertEventBatchRepository(jdbcTemplate, -10))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
