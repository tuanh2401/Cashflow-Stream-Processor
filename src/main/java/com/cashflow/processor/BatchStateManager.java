package com.cashflow.processor;

import com.cashflow.domain.AuditLog;
import com.cashflow.domain.AuditLogStatus;
import com.cashflow.domain.DomainConstraints;
import com.cashflow.repository.AuditLogRepository;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class BatchStateManager {

    private static final BigDecimal ONE_THOUSAND = BigDecimal.valueOf(1000);
    private static final BigDecimal ZERO_TPS = BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);

    public record ActiveBatchContext(long generation, String batchName) {
    }

    private final AuditLogRepository auditLogRepository;
    private final Object lifecycleLock = new Object();
    private long nextGeneration = 0L;
    private volatile BatchRun currentRun = BatchRun.idle();

    public BatchStateManager(AuditLogRepository auditLogRepository) {
        if (auditLogRepository == null) {
            throw new IllegalArgumentException("auditLogRepository must not be null");
        }
        this.auditLogRepository = auditLogRepository;
    }

    public long tryStartBatch(String batchName, long expectedTransactions) {
        return tryStartBatch(batchName, expectedTransactions, null);
    }

    public long tryStartBatch(String batchName, long expectedTransactions, Runnable prepareAction) {
        if (batchName == null || batchName.isBlank() || batchName.length() > DomainConstraints.MAX_BATCH_NAME_LENGTH) {
            throw new IllegalArgumentException(
                    "batchName must be non-blank and <= " + DomainConstraints.MAX_BATCH_NAME_LENGTH + " chars");
        }
        if (expectedTransactions <= 0) {
            throw new IllegalArgumentException("expectedTransactions must be positive, got: " + expectedTransactions);
        }

        final BatchRun run;
        synchronized (lifecycleLock) {
            if (this.currentRun.status == BatchStatus.RUNNING) {
                throw new BatchAlreadyRunningException("Audit batch '" + this.currentRun.batchName + "' is already RUNNING");
            }
            long gen = ++this.nextGeneration;
            run = new BatchRun(gen, batchName, expectedTransactions, prepareAction == null);
            this.currentRun = run;
        }

        if (prepareAction != null) {
            try {
                prepareAction.run();
            } catch (RuntimeException | Error ex) {
                markFailed(run.generation, ErrorMessages.format(ex));
                throw ex;
            }
            synchronized (lifecycleLock) {
                if (this.currentRun == run && run.status == BatchStatus.RUNNING) {
                    run.acceptingEvents = true;
                }
            }
        }

        log.info("Started audit batch '{}' (gen={}, expectedTransactions={})", batchName, run.generation, expectedTransactions);
        return run.generation;
    }

    public void markFailed(String reason) {
        markFailedInternal(null, reason);
    }

    public void markFailed(long generation, String reason) {
        markFailedInternal(generation, reason);
    }

    public boolean isRunning() {
        return this.currentRun.status == BatchStatus.RUNNING;
    }

    public boolean isGenerationActive(long generation) {
        BatchRun run = this.currentRun;
        return run.generation == generation && run.acceptingEvents && run.status == BatchStatus.RUNNING;
    }

    public ActiveBatchContext getActiveBatch() {
        BatchRun run = this.currentRun;
        if (!run.acceptingEvents || run.status != BatchStatus.RUNNING) {
            return null;
        }
        return new ActiveBatchContext(run.generation, run.batchName);
    }

    public void recordBatchOutcome(
            long generation,
            long processedDelta,
            long skippedDelta,
            long alertDelta,
            long seenDelta
    ) {
        if (processedDelta < 0 || skippedDelta < 0 || alertDelta < 0 || seenDelta < 0) {
            throw new IllegalArgumentException("Batch outcome deltas must be non-negative");
        }
        BatchRun run = this.currentRun;
        long currentSeen;
        run.outcomeLock.readLock().lock();
        try {
            if (run.generation != generation || !run.acceptingEvents || run.status != BatchStatus.RUNNING) {
                log.warn("Ignoring batch outcome for inactive/stale generation={} (currentGen={}, status={})",
                        generation, run.generation, run.status);
                return;
            }

            // Strict finalization visibility order on the isolated BatchRun instance:
            // Dependent counters MUST be updated BEFORE advancing totalSeenCount.
            if (processedDelta > 0) {
                run.processedCount.addAndGet(processedDelta);
            }
            if (skippedDelta > 0) {
                run.skippedCount.addAndGet(skippedDelta);
            }
            if (alertDelta > 0) {
                run.alertCount.addAndGet(alertDelta);
            }

            currentSeen = seenDelta > 0 ? run.totalSeenCount.addAndGet(seenDelta) : run.totalSeenCount.get();
        } finally {
            run.outcomeLock.readLock().unlock();
        }

        if (currentSeen >= run.expectedTransactions) {
            tryFinalize(run);
        }
    }

    public BatchSnapshot getSnapshot() {
        synchronized (lifecycleLock) {
            BatchRun run = this.currentRun;
            long processed = run.processedCount.get();
            long skipped = run.skippedCount.get();
            long alerts = run.alertCount.get();
            long seen = run.totalSeenCount.get();

            long elapsedMs;
            if (run.status == BatchStatus.IDLE) {
                elapsedMs = 0L;
            } else if (run.status == BatchStatus.RUNNING) {
                elapsedMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - run.startNanos));
            } else {
                elapsedMs = run.finalElapsedMs;
            }

            BigDecimal tps = calculateTps(processed, elapsedMs);
            return new BatchSnapshot(
                    run.status,
                    run.batchName,
                    run.expectedTransactions,
                    seen,
                    processed,
                    skipped,
                    alerts,
                    elapsedMs,
                    tps,
                    run.startedAt,
                    run.completedAt,
                    run.failureReason
            );
        }
    }

    private void markFailedInternal(Long expectedGeneration, String reason) {
        synchronized (lifecycleLock) {
            BatchRun run = this.currentRun;
            if (run.status != BatchStatus.RUNNING) {
                return;
            }
            if (expectedGeneration != null && run.generation != expectedGeneration) {
                return;
            }
            if (!run.finalized.compareAndSet(false, true)) {
                log.info("Skipping markFailed for batch '{}' (gen={}): finalization already owns lifecycle",
                        run.batchName, run.generation);
                return;
            }
            transitionRunToFailedLocked(run, reason);
        }
    }

    private void tryFinalize(BatchRun run) {
        if (run.status != BatchStatus.RUNNING) {
            return;
        }
        if (!run.finalized.compareAndSet(false, true)) {
            return;
        }
        // Drain any in-flight recordBatchOutcome readLock holders before snapshotting counters for AUDIT_LOG
        run.outcomeLock.writeLock().lock();
        try {
            run.acceptingEvents = false;
        } finally {
            run.outcomeLock.writeLock().unlock();
        }

        long elapsedMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - run.startNanos));
        long totalProcessed = run.processedCount.get();
        long totalAlerts = run.alertCount.get();
        BigDecimal tps = calculateTps(totalProcessed, elapsedMs);
        LocalDateTime now = LocalDateTime.now();

        AuditLog auditLog = AuditLog.builder()
                .batchName(run.batchName)
                .totalTransactions(totalProcessed)
                .totalAlerts(totalAlerts)
                .executionTimeMs(elapsedMs)
                .tps(tps)
                .status(AuditLogStatus.SUCCESS.name())
                .createdAt(now)
                .build();

        try {
            auditLogRepository.save(auditLog);
        } catch (RuntimeException | Error ex) {
            log.error("Failed to persist AUDIT_LOG for batch '{}'", run.batchName, ex);
            synchronized (lifecycleLock) {
                transitionRunToFailedLocked(run, "Failed to persist AUDIT_LOG: " + ErrorMessages.format(ex));
            }
            throw ex;
        }

        synchronized (lifecycleLock) {
            run.finalElapsedMs = elapsedMs;
            run.completedAt = now;
            run.status = BatchStatus.COMPLETED;
        }
        log.info("Completed audit batch '{}': processed={}, skipped={}, alerts={}, elapsedMs={}, tps={}",
                run.batchName, totalProcessed, run.skippedCount.get(), totalAlerts, elapsedMs, tps);
    }

    private void transitionRunToFailedLocked(BatchRun run, String reason) {
        run.outcomeLock.writeLock().lock();
        try {
            run.acceptingEvents = false;
        } finally {
            run.outcomeLock.writeLock().unlock();
        }
        run.finalElapsedMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - run.startNanos));
        run.completedAt = LocalDateTime.now();
        run.failureReason = (reason != null && !reason.isBlank()) ? reason : "Unknown batch failure";
        run.status = BatchStatus.FAILED;
        log.error("Marked audit batch '{}' (gen={}) as FAILED: {}", run.batchName, run.generation, run.failureReason);
    }

    private BigDecimal calculateTps(long processed, long elapsedMs) {
        if (processed <= 0) {
            return ZERO_TPS;
        }
        long effectiveMs = Math.max(1L, elapsedMs);
        BigDecimal tps = BigDecimal.valueOf(processed)
                .multiply(ONE_THOUSAND)
                .divide(BigDecimal.valueOf(effectiveMs), 2, RoundingMode.HALF_UP);
        return tps.compareTo(DomainConstraints.MAX_DECIMAL_19_2) > 0 ? DomainConstraints.MAX_DECIMAL_19_2 : tps;
    }
}
