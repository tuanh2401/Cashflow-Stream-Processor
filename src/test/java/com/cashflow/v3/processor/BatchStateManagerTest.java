package com.cashflow.v3.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.v3.domain.AuditLog;
import com.cashflow.v3.repository.AuditLogRepository;
import java.math.BigDecimal;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;

@ExtendWith(MockitoExtension.class)
class BatchStateManagerTest {

    @Mock
    private AuditLogRepository auditLogRepository;

    private BatchStateManager manager;

    @BeforeEach
    void setUp() {
        manager = new BatchStateManager(auditLogRepository);
    }

    @Test
    void initialState_isIdleAndNotRunning() {
        assertThat(manager.isRunning()).isFalse();
        assertThat(manager.getActiveBatch()).isNull();
        BatchSnapshot snapshot = manager.getSnapshot();
        assertThat(snapshot.status()).isEqualTo(BatchStatus.IDLE);
        assertThat(snapshot.processedCount()).isZero();
        assertThat(snapshot.alertCount()).isZero();
    }

    @Test
    void tryStartAndRecordOutcome_reachesExpected_finalizesOnceAndPersistsAuditLog() {
        long gen = manager.tryStartBatch("BATCH-01", 10);
        assertThat(manager.isRunning()).isTrue();
        assertThat(manager.getActiveBatch()).isEqualTo(new BatchStateManager.ActiveBatchContext(gen, "BATCH-01"));

        manager.recordBatchOutcome(gen, 4, 1, 2, 5);
        assertThat(manager.isRunning()).isTrue();
        verify(auditLogRepository, never()).save(any());

        manager.recordBatchOutcome(gen, 5, 0, 1, 5);
        assertThat(manager.isRunning()).isFalse();
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(manager.getSnapshot().processedCount()).isEqualTo(9);
        assertThat(manager.getSnapshot().skippedCount()).isEqualTo(1);
        assertThat(manager.getSnapshot().alertCount()).isEqualTo(3);
        assertThat(manager.getSnapshot().totalSeenCount()).isEqualTo(10);

        ArgumentCaptor<AuditLog> captor = ArgumentCaptor.forClass(AuditLog.class);
        verify(auditLogRepository, times(1)).save(captor.capture());
        AuditLog log = captor.getValue();
        assertThat(log.getBatchName()).isEqualTo("BATCH-01");
        assertThat(log.getTotalTransactions()).isEqualTo(9);
        assertThat(log.getTotalAlerts()).isEqualTo(3);
        assertThat(log.getExecutionTimeMs()).isGreaterThanOrEqualTo(1L);
        assertThat(log.getTps()).isGreaterThan(BigDecimal.ZERO);
        assertThat(log.getStatus()).isEqualTo("SUCCESS");
        assertThat(log.getCreatedAt()).isNotNull();
    }

    @Test
    void tryStartBatch_whileAlreadyRunning_throwsBatchAlreadyRunningException() {
        manager.tryStartBatch("BATCH-01", 100);

        assertThatThrownBy(() -> manager.tryStartBatch("BATCH-02", 100))
                .isInstanceOf(BatchAlreadyRunningException.class);
        assertThat(manager.getSnapshot().batchName()).isEqualTo("BATCH-01");
    }

    @Test
    void tryStartBatch_prepareActionThrows_transitionsToFailedSoNextBatchCanStart() {
        assertThatThrownBy(() -> manager.tryStartBatch("BATCH-FAIL", 100, () -> {
            // While prepareAction is running, getActiveBatch must be null so stale Kafka events cannot enter
            assertThat(manager.getActiveBatch()).isNull();
            throw new IllegalStateException("Cache reload DB error");
        })).isInstanceOf(IllegalStateException.class);

        BatchSnapshot failedSnapshot = manager.getSnapshot();
        assertThat(failedSnapshot.status()).isEqualTo(BatchStatus.FAILED);
        assertThat(failedSnapshot.failureReason()).contains("Cache reload DB error");
        assertThat(manager.isRunning()).isFalse();

        // Subsequent start MUST succeed (not stuck in RUNNING)
        long nextGen = manager.tryStartBatch("BATCH-RETRY", 50);
        assertThat(nextGen).isGreaterThan(1L);
        assertThat(manager.isRunning()).isTrue();
    }

    @Test
    void markFailed_transitionsRunningToFailedAndAllowsRestart() {
        long gen = manager.tryStartBatch("BATCH-01", 100);
        manager.markFailed(gen, "Kafka producer flush failed");

        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.FAILED);
        assertThat(manager.getSnapshot().failureReason()).isEqualTo("Kafka producer flush failed");
        assertThat(manager.isRunning()).isFalse();

        manager.tryStartBatch("BATCH-02", 100);
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.RUNNING);
        assertThat(manager.getSnapshot().failureReason()).isNull();
    }

    @Test
    void recordBatchOutcome_staleGeneration_isIgnoredCleanly() {
        long gen1 = manager.tryStartBatch("BATCH-1", 10);
        manager.markFailed(gen1, "Aborted");
        long gen2 = manager.tryStartBatch("BATCH-2", 10);

        // Stale worker from gen1 reports completion
        manager.recordBatchOutcome(gen1, 10, 0, 5, 10);

        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.RUNNING);
        assertThat(manager.getSnapshot().processedCount()).isZero();
        assertThat(manager.getSnapshot().alertCount()).isZero();
        assertThat(gen2).isGreaterThan(gen1);
    }

    @Test
    void finalize_auditLogSaveFails_transitionsToFailedAndPropagates() {
        when(auditLogRepository.save(any(AuditLog.class)))
                .thenThrow(new DataAccessResourceFailureException("SQL Server unavailable"));
        long gen = manager.tryStartBatch("BATCH-DB-ERR", 5);

        assertThatThrownBy(() -> manager.recordBatchOutcome(gen, 5, 0, 1, 5))
                .isInstanceOf(DataAccessResourceFailureException.class);

        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.FAILED);
        assertThat(manager.isRunning()).isFalse();
    }

    @Test
    void tryStartBatch_invalidArguments_throwIllegalArgumentException() {
        assertThatThrownBy(() -> new BatchStateManager(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.tryStartBatch("  ", 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.tryStartBatch("A".repeat(101), 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.tryStartBatch("BATCH-1", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.tryStartBatch("BATCH-1", -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void negativeDeltasAndNoOpMarkFailed_handledDefensively() {
        long gen = manager.tryStartBatch("BATCH-NEG", 10);

        assertThatThrownBy(() -> manager.recordBatchOutcome(gen, -1, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.recordBatchOutcome(gen, 0, -1, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.recordBatchOutcome(gen, 0, 0, -1, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.recordBatchOutcome(gen, 0, 0, 0, -1))
                .isInstanceOf(IllegalArgumentException.class);

        // Blank reason falls back to default non-blank failureReason
        manager.markFailed("   ");
        assertThat(manager.getSnapshot().status()).isEqualTo(BatchStatus.FAILED);
        assertThat(manager.getSnapshot().failureReason()).isNotBlank();

        // markFailed on already FAILED or COMPLETED or IDLE is a safe no-op
        String firstReason = manager.getSnapshot().failureReason();
        manager.markFailed("Second overwrite attempt");
        assertThat(manager.getSnapshot().failureReason()).isEqualTo(firstReason);
    }
}
