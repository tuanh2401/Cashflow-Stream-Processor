package com.example.cashflowproject.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Entity
@Table(name = "LIMIT_CONFIG")
@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class LimitConfig {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(name = "rule_type",nullable = false,unique = true,length = 50)
    private String ruleType;
    @Column(name = "threshold_amount",nullable = false,precision = 19,scale = 2)
    private BigDecimal thresholdAmount;
    @Column(name = "currency",nullable = false,length = 10)
    @Builder.Default
    private String currency = "VND";
    @Column(name = "status",nullable = false,length = 20)
    @Builder.Default
    private String status = "ACTIVE";
    @Column(name = "created_at")
    private LocalDateTime createdAt;
    @PrePersist
    public void prePersist(){
        this.createdAt = LocalDateTime.now();
    }



}
