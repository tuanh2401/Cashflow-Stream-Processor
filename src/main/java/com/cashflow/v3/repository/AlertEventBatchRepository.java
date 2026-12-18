package com.cashflow.v3.repository;

import com.cashflow.v3.domain.AlertEvent;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class AlertEventBatchRepository {

    public static final String INSERT_SQL = """
            INSERT INTO dbo.ALERT_EVENT (
                batch_name,
                transaction_id,
                account_id,
                rule_code,
                violated_amount,
                threshold_amount,
                description,
                status,
                event_timestamp,
                created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String DEFAULT_STATUS = "OPEN";
    private static final int MAX_ID_LENGTH = 100;
    private static final int MAX_DESCRIPTION_LENGTH = 500;
    private static final int MAX_STATUS_LENGTH = 30;
    private static final int MAX_DECIMAL_SCALE = 18;
    private static final BigDecimal MAX_DECIMAL_19_2 = new BigDecimal("99999999999999999.99");
    private static final int MIN_SQL_YEAR = 1;
    private static final int MAX_SQL_YEAR = 9999;

    private final JdbcTemplate jdbcTemplate;
    private final int batchSize;

    public AlertEventBatchRepository(
            JdbcTemplate jdbcTemplate,
            @Value("${cashflow.audit.alert-batch-size:1000}") int batchSize
    ) {
        if (jdbcTemplate == null) {
            throw new IllegalArgumentException("jdbcTemplate must not be null");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        this.jdbcTemplate = jdbcTemplate;
        this.batchSize = batchSize;
    }

    @Transactional
    public int batchInsert(List<AlertEvent> alerts) {
        if (alerts == null || alerts.isEmpty()) {
            return 0;
        }
        List<AlertEvent> validAlerts = alerts.stream()
                .filter(Objects::nonNull)
                .toList();
        if (validAlerts.isEmpty()) {
            return 0;
        }
        for (AlertEvent alert : validAlerts) {
            validateAlert(alert);
        }

        jdbcTemplate.batchUpdate(INSERT_SQL, validAlerts, batchSize, (ps, alert) -> {
            LocalDateTime createdAt = alert.getCreatedAt() != null ? alert.getCreatedAt() : LocalDateTime.now();
            String status = (alert.getStatus() != null && !alert.getStatus().isBlank())
                    ? alert.getStatus()
                    : DEFAULT_STATUS;
            ps.setString(1, alert.getBatchName());
            ps.setString(2, alert.getTransactionId());
            ps.setString(3, alert.getAccountId());
            ps.setString(4, alert.getRuleCode().name());
            ps.setBigDecimal(5, alert.getViolatedAmount());
            ps.setBigDecimal(6, alert.getThresholdAmount());
            ps.setString(7, alert.getDescription());
            ps.setString(8, status);
            ps.setTimestamp(9, Timestamp.valueOf(alert.getEventTimestamp()));
            ps.setTimestamp(10, Timestamp.valueOf(createdAt));
        });
        return validAlerts.size();
    }

    private void validateAlert(AlertEvent alert) {
        if (alert.getBatchName() == null || alert.getBatchName().isBlank() || alert.getBatchName().length() > MAX_ID_LENGTH) {
            throw new IllegalArgumentException("AlertEvent.batchName must be non-blank and <= " + MAX_ID_LENGTH + " chars");
        }
        if (alert.getTransactionId() == null || alert.getTransactionId().isBlank() || alert.getTransactionId().length() > MAX_ID_LENGTH) {
            throw new IllegalArgumentException("AlertEvent.transactionId must be non-blank and <= " + MAX_ID_LENGTH + " chars");
        }
        if (alert.getAccountId() == null || alert.getAccountId().isBlank() || alert.getAccountId().length() > MAX_ID_LENGTH) {
            throw new IllegalArgumentException("AlertEvent.accountId must be non-blank and <= " + MAX_ID_LENGTH + " chars");
        }
        if (alert.getRuleCode() == null) {
            throw new IllegalArgumentException("AlertEvent.ruleCode must not be null");
        }
        validatePositiveDecimal19_2(alert.getViolatedAmount(), "violatedAmount");
        validatePositiveDecimal19_2(alert.getThresholdAmount(), "thresholdAmount");
        if (alert.getDescription() != null && alert.getDescription().length() > MAX_DESCRIPTION_LENGTH) {
            throw new IllegalArgumentException("AlertEvent.description must be <= " + MAX_DESCRIPTION_LENGTH + " chars");
        }
        if (alert.getStatus() != null && alert.getStatus().length() > MAX_STATUS_LENGTH) {
            throw new IllegalArgumentException("AlertEvent.status must be <= " + MAX_STATUS_LENGTH + " chars");
        }
        if (alert.getEventTimestamp() == null) {
            throw new IllegalArgumentException("AlertEvent.eventTimestamp must not be null");
        }
        int year = alert.getEventTimestamp().getYear();
        if (year < MIN_SQL_YEAR || year > MAX_SQL_YEAR) {
            throw new IllegalArgumentException("AlertEvent.eventTimestamp year must be in [1, 9999], got: " + year);
        }
        if (alert.getCreatedAt() != null) {
            int createdYear = alert.getCreatedAt().getYear();
            if (createdYear < MIN_SQL_YEAR || createdYear > MAX_SQL_YEAR) {
                throw new IllegalArgumentException("AlertEvent.createdAt year must be in [1, 9999], got: " + createdYear);
            }
        }
    }

    private void validatePositiveDecimal19_2(BigDecimal value, String fieldName) {
        if (value == null) {
            throw new IllegalArgumentException("AlertEvent." + fieldName + " must not be null");
        }
        long integerDigits = (long) value.precision() - value.scale();
        if (Math.abs((long) value.scale()) > MAX_DECIMAL_SCALE || integerDigits > 17L
                || value.compareTo(BigDecimal.ZERO) <= 0
                || value.compareTo(MAX_DECIMAL_19_2) > 0) {
            throw new IllegalArgumentException("AlertEvent." + fieldName + " out of SQL Server DECIMAL(19,2) positive range");
        }
    }
}
