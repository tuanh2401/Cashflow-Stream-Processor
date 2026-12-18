package com.cashflow.v3.processor;

import com.cashflow.v3.api.dto.AuditStartResponse;
import com.cashflow.v3.api.dto.AuditStatusResponse;
import com.cashflow.v3.api.dto.LimitConfigResponse;
import com.cashflow.v3.config.RuleConfigCache;
import com.cashflow.v3.generator.MockTransactionGenerator;
import com.cashflow.v3.messaging.TransactionKafkaProducer;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class AuditOrchestrationService {

    private final BatchStateManager batchStateManager;
    private final RuleConfigCache ruleConfigCache;
    private final TransactionProcessor transactionProcessor;
    private final MockTransactionGenerator mockTransactionGenerator;
    private final TransactionKafkaProducer transactionKafkaProducer;
    private final Executor auditTaskExecutor;
    private final AtomicBoolean producerTaskRunning = new AtomicBoolean(false);
    private final String bootToken = UUID.randomUUID().toString().replace("-", "").substring(0, 8);

    public AuditOrchestrationService(
            BatchStateManager batchStateManager,
            RuleConfigCache ruleConfigCache,
            TransactionProcessor transactionProcessor,
            MockTransactionGenerator mockTransactionGenerator,
            TransactionKafkaProducer transactionKafkaProducer,
            @Qualifier("auditTaskExecutor") Executor auditTaskExecutor
    ) {
        if (batchStateManager == null) {
            throw new IllegalArgumentException("batchStateManager must not be null");
        }
        if (ruleConfigCache == null) {
            throw new IllegalArgumentException("ruleConfigCache must not be null");
        }
        if (transactionProcessor == null) {
            throw new IllegalArgumentException("transactionProcessor must not be null");
        }
        if (mockTransactionGenerator == null) {
            throw new IllegalArgumentException("mockTransactionGenerator must not be null");
        }
        if (transactionKafkaProducer == null) {
            throw new IllegalArgumentException("transactionKafkaProducer must not be null");
        }
        if (auditTaskExecutor == null) {
            throw new IllegalArgumentException("auditTaskExecutor must not be null");
        }
        this.batchStateManager = batchStateManager;
        this.ruleConfigCache = ruleConfigCache;
        this.transactionProcessor = transactionProcessor;
        this.mockTransactionGenerator = mockTransactionGenerator;
        this.transactionKafkaProducer = transactionKafkaProducer;
        this.auditTaskExecutor = auditTaskExecutor;
    }

    public AuditStartResponse startAudit(String batchName, long totalTransactions) {
        if (batchName == null || batchName.isBlank()) {
            throw new IllegalArgumentException("batchName must not be blank");
        }
        String normalizedBatchName = batchName.trim();

        if (!producerTaskRunning.compareAndSet(false, true)) {
            throw new BatchAlreadyRunningException("Previous audit batch producer is still active or stopping");
        }

        final long generation;
        try {
            generation = batchStateManager.tryStartBatch(normalizedBatchName, totalTransactions, () -> {
                ruleConfigCache.reload();
                transactionProcessor.resetState();
                transactionKafkaProducer.resetFailureTracking();
            });
        } catch (RuntimeException | Error ex) {
            producerTaskRunning.set(false);
            throw ex;
        }

        BatchSnapshot startedSnapshot = batchStateManager.getSnapshot();
        AuditStartResponse response = new AuditStartResponse(
                normalizedBatchName,
                BatchStatus.RUNNING,
                totalTransactions,
                startedSnapshot.startedAt()
        );

        try {
            auditTaskExecutor.execute(() -> {
                try {
                    streamTransactionsToKafka(generation, normalizedBatchName, totalTransactions);
                } finally {
                    producerTaskRunning.set(false);
                }
            });
        } catch (RuntimeException | Error ex) {
            producerTaskRunning.set(false);
            batchStateManager.markFailed(generation, "Failed to schedule async audit producer: " + formatError(ex));
            throw ex;
        }

        return response;
    }

    public AuditStatusResponse getStatus() {
        return AuditStatusResponse.from(batchStateManager.getSnapshot());
    }

    public List<LimitConfigResponse> getActiveConfigs() {
        return ruleConfigCache.getAllConfigs().values().stream()
                .map(LimitConfigResponse::from)
                .toList();
    }

    public List<LimitConfigResponse> reloadConfigs() {
        ruleConfigCache.reload();
        return getActiveConfigs();
    }

    private void streamTransactionsToKafka(long generation, String batchName, long totalTransactions) {
        if (!batchStateManager.isGenerationActive(generation)) {
            log.warn("Aborting Kafka streaming before start for batch '{}' (gen={}): batch is no longer active",
                    batchName, generation);
            return;
        }
        try {
            // Boot- and generation-scoped compact prefix avoids cross-restart ID collisions and keeps txId <= 100 chars
            String runPrefix = "B" + bootToken + "G" + generation;
            long streamed = mockTransactionGenerator.generateAndStream(
                    totalTransactions,
                    runPrefix,
                    event -> {
                        if (!batchStateManager.isGenerationActive(generation)) {
                            throw new BatchAbortedException(generation);
                        }
                        transactionKafkaProducer.send(event);
                    }
            );
            if (!batchStateManager.isGenerationActive(generation)) {
                log.warn("Skipping Kafka flush for batch '{}' (gen={}) after {} events: batch is no longer active",
                        batchName, generation, streamed);
                return;
            }
            transactionKafkaProducer.flush();
            log.info("Finished publishing {} transactions for batch '{}' (gen={}) to Kafka",
                    streamed, batchName, generation);
        } catch (BatchAbortedException ex) {
            log.warn("Aborted Kafka streaming mid-run for batch '{}' (gen={}): batch transitioned out of RUNNING",
                    batchName, generation);
        } catch (RuntimeException | Error ex) {
            log.error("Async Kafka publishing failed for batch '{}' (gen={})", batchName, generation, ex);
            batchStateManager.markFailed(generation, "Kafka publish failed: " + formatError(ex));
        }
    }

    private String formatError(Throwable ex) {
        return (ex.getMessage() != null && !ex.getMessage().isBlank())
                ? ex.getMessage()
                : ex.getClass().getSimpleName();
    }

    private static final class BatchAbortedException extends RuntimeException {
        private BatchAbortedException(long generation) {
            super("Batch generation " + generation + " is no longer active");
        }
    }
}
