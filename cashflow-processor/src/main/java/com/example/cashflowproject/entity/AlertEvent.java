package com.example.cashflowproject.entity;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Entity
@Table(name = "ALERT_EVENT")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class AlertEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "transaction_id", nullable = false, length = 100)
    private String transactionId;

    @Column(name = "account_id", nullable = false, length = 50)
    private String accountId;

    @Column(name = "rule_type", nullable = false, length = 50)
    private String ruleType; // "SINGLE_LIMIT" hoặc "CUMULATIVE_LIMIT"

    @Column(name = "amount", nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(name = "limit_threshold", nullable = false, precision = 19, scale = 2)
    private BigDecimal limitThreshold;

    @Column(name = "message", length = 500)
    private String message;

    @Column(name = "status", length = 20)
    @Builder.Default
    private String status = "NEW";

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    public void prePersist() {
        this.createdAt = LocalDateTime.now();
    }
}