package com.example.cashflowproject.entity;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Entity
@Table(name = "AUDIT_LOG")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class AuditLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "batch_name", nullable = false, length = 100)
    private String batchName; // Ví dụ: "BATCH_1M_TRANSACTIONS"

    @Column(name = "total_transactions", nullable = false)
    private int totalTransactions; // 1.000.000

    @Column(name = "total_violations", nullable = false)
    private int totalViolations; // 2

    @Column(name = "execution_time_ms", nullable = false)
    private long executionTimeMs; // mili-giây chạy

    @Column(name = "throughput_tps", precision = 10, scale = 2)
    private BigDecimal throughputTps; // Tốc độ (giao dịch / giây)

    @Column(name = "status", nullable = false, length = 20)
    private String status; // "SUCCESS" hoặc "FAILED"

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    public void prePersist() {
        this.createdAt = LocalDateTime.now();
    }
}