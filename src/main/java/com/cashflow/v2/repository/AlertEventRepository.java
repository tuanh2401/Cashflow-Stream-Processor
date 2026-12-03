package com.cashflow.v2.repository;

import com.cashflow.v2.domain.model.AlertEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

/**
 * Spring Data JPA repository for dbo.ALERT_EVENT.
 */
public interface AlertEventRepository extends JpaRepository<AlertEvent, Long> {

    List<AlertEvent> findByBatchName(String batchName);
}
