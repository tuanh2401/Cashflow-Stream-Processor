package com.cashflow.repository;

import com.cashflow.domain.AlertEvent;
import com.cashflow.domain.AlertStatus;
import com.cashflow.domain.DomainConstraints;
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

    private final JdbcTemplate jdbcTemplate;
    private final int batchSize;

    public AlertEventBatchRepository(
            JdbcTemplate jdbcTemplate,
            @Value("${cashflow.audit.alert-batch-size}") int batchSize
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
                    : AlertStatus.OPEN.name();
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
        if (alert.getBatchName() == null || alert.getBatchName().isBlank()
                || alert.getBatchName().length() > DomainConstraints.MAX_BATCH_NAME_LENGTH) {
            throw new IllegalArgumentException(
                    "AlertEvent.batchName must be non-blank and <= " + DomainConstraints.MAX_BATCH_NAME_LENGTH + " chars");
        }
        if (alert.getTransactionId() == null || alert.getTransactionId().isBlank()
                || alert.getTransactionId().length() > DomainConstraints.MAX_TRANSACTION_ID_LENGTH) {
            throw new IllegalArgumentException(
                    "AlertEvent.transactionId must be non-blank and <= " + DomainConstraints.MAX_TRANSACTION_ID_LENGTH + " chars");
        }
        if (alert.getAccountId() == null || alert.getAccountId().isBlank()
                || alert.getAccountId().length() > DomainConstraints.MAX_ACCOUNT_ID_LENGTH) {
            throw new IllegalArgumentException(
                    "AlertEvent.accountId must be non-blank and <= " + DomainConstraints.MAX_ACCOUNT_ID_LENGTH + " chars");
        }
        if (alert.getRuleCode() == null) {
            throw new IllegalArgumentException("AlertEvent.ruleCode must not be null");
        }
        validatePositiveDecimal19_2(alert.getViolatedAmount(), "violatedAmount");
        validatePositiveDecimal19_2(alert.getThresholdAmount(), "thresholdAmount");
        if (alert.getDescription() != null && alert.getDescription().length() > DomainConstraints.MAX_DESCRIPTION_LENGTH) {
            throw new IllegalArgumentException(
                    "AlertEvent.description must be <= " + DomainConstraints.MAX_DESCRIPTION_LENGTH + " chars");
        }
        if (alert.getStatus() != null && alert.getStatus().length() > DomainConstraints.MAX_STATUS_LENGTH) {
            throw new IllegalArgumentException(
                    "AlertEvent.status must be <= " + DomainConstraints.MAX_STATUS_LENGTH + " chars");
        }
        if (alert.getEventTimestamp() == null) {
            throw new IllegalArgumentException("AlertEvent.eventTimestamp must not be null");
        }
        int year = alert.getEventTimestamp().getYear();
        if (year < DomainConstraints.MIN_SQL_YEAR || year > DomainConstraints.MAX_SQL_YEAR) {
            throw new IllegalArgumentException("AlertEvent.eventTimestamp year must be in [1, 9999], got: " + year);
        }
        if (alert.getCreatedAt() != null) {
            int createdYear = alert.getCreatedAt().getYear();
            if (createdYear < DomainConstraints.MIN_SQL_YEAR || createdYear > DomainConstraints.MAX_SQL_YEAR) {
                throw new IllegalArgumentException("AlertEvent.createdAt year must be in [1, 9999], got: " + createdYear);
            }
        }
    }

    private void validatePositiveDecimal19_2(BigDecimal value, String fieldName) {
        if (value == null) {
            throw new IllegalArgumentException("AlertEvent." + fieldName + " must not be null");
        }
        long integerDigits = (long) value.precision() - value.scale();
        if (Math.abs((long) value.scale()) > DomainConstraints.MAX_DECIMAL_SCALE
                || integerDigits > DomainConstraints.MAX_DECIMAL_19_2_INTEGER_DIGITS
                || value.compareTo(BigDecimal.ZERO) <= 0
                || value.compareTo(DomainConstraints.MAX_DECIMAL_19_2) > 0) {
            throw new IllegalArgumentException("AlertEvent." + fieldName + " out of SQL Server DECIMAL(19,2) positive range");
        }
    }
}
