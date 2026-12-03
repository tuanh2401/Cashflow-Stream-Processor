package com.cashflow.v2.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * JPA entity for dbo.ALERT_EVENT representing an AML violation alert.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(name = "ALERT_EVENT", schema = "dbo")
public class AlertEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "batch_name", nullable = false, length = 100)
    private String batchName;

    @Column(name = "transaction_id", nullable = false, length = 64)
    private String transactionId;

    @Column(name = "account_id", nullable = false, length = 64)
    private String accountId;

    @Enumerated(EnumType.STRING)
    @Column(name = "rule_code", nullable = false, length = 50)
    private RuleCode ruleCode;

    @Column(name = "violated_amount", nullable = false, precision = 19, scale = 2)
    private BigDecimal violatedAmount;

    @Column(name = "threshold_amount", nullable = false, precision = 19, scale = 2)
    private BigDecimal thresholdAmount;

    @Column(name = "description", length = 500)
    private String description;

    @Column(name = "status", nullable = false, length = 30)
    private String status;

    @Column(name = "event_timestamp", nullable = false)
    private LocalDateTime eventTimestamp;

    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private LocalDateTime createdAt;

    public static AlertEvent open(
            String batchName,
            TransactionEvent event,
            RuleCode ruleCode,
            BigDecimal violatedAmount,
            BigDecimal thresholdAmount,
            String description
    ) {
        return AlertEvent.builder()
                .batchName(batchName)
                .transactionId(event.transactionId())
                .accountId(event.accountId())
                .ruleCode(ruleCode)
                .violatedAmount(violatedAmount)
                .thresholdAmount(thresholdAmount)
                .description(description)
                .status("OPEN")
                .eventTimestamp(event.timestamp())
                .build();
    }
}
