package com.cashflow.v2.repository;

import com.cashflow.v2.domain.model.AuditLog;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

/**
 * Spring Data JPA repository for dbo.AUDIT_LOG.
 */
public interface AuditLogRepository extends JpaRepository<AuditLog, Long> {

    Optional<AuditLog> findTopByOrderByIdDesc();
}
