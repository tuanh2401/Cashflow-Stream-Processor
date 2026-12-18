package com.cashflow.v3.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.v3.api.dto.AuditStartResponse;
import com.cashflow.v3.api.dto.AuditStatusResponse;
import com.cashflow.v3.api.dto.LimitConfigResponse;
import com.cashflow.v3.config.RuleConfigCache;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.generator.MockTransactionGenerator;
import com.cashflow.v3.messaging.KafkaPublishException;
import com.cashflow.v3.messaging.TransactionKafkaProducer;
import com.cashflow.v3.repository.AlertEventBatchRepository;
import com.cashflow.v3.repository.AuditLogRepository;
import com.cashflow.v3.repository.LimitConfigRepository;
import com.cashflow.v3.rule.CumulativeLimitRule;
import com.cashflow.v3.rule.MuleAccountRule;
import com.cashflow.v3.rule.RuleEngine;
import com.cashflow.v3.rule.SingleLimitRule;
import com.cashflow.v3.rule.SlidingLimitRule;
import com.cashflow.v3.state.BoundedIdempotencyStore;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class AuditOrchestrationServiceTest {

    private LimitConfigRepository limitConfigRepository;
    private AuditLogRepository auditLogRepository;
    private AlertEventBatchRepository alertEventBatchRepository;
    private RuleConfigCache ruleConfigCache;
    private BatchStateManager batchStateManager;
    private TransactionProcessor transactionProcessor;
    private MockTransactionGenerator generator;
    private TransactionKafkaProducer producer;
    private KafkaTemplate<Object, Object> kafkaTemplate;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        limitConfigRepository = mock(LimitConfigRepository.class);
        when(limitConfigRepository.findAll()).thenReturn(List.of(
                cfg(RuleCode.SINGLE_LIMIT, "1000000000.00"),
                cfg(RuleCode.SLIDING_LIMIT, "800000000.00"),
                cfg(RuleCode.CUMULATIVE_LIMIT, "5000000000.00"),
                cfg(RuleCode.MULE_ACCOUNT, "5000000000.00")
        ));

        auditLogRepository = mock(AuditLogRepository.class);
        alertEventBatchRepository = mock(AlertEventBatchRepository.class);
        when(alertEventBatchRepository.batchInsert(anyList()))
                .thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());

        ruleConfigCache = new RuleConfigCache(limitConfigRepository);
        batchStateManager = new BatchStateManager(auditLogRepository);
        transactionProcessor = new TransactionProcessor(
                batchStateManager,
                new BoundedIdempotencyStore(10_000),
                new RuleEngine(List.of(new SingleLimitRule(), new SlidingLimitRule(),
                        new CumulativeLimitRule(), new MuleAccountRule()), ruleConfigCache),
                alertEventBatchRepository,
                "08:00:00", "09:00:00", 60, 10_000, 1_000
        );
        generator = new MockTransactionGenerator();

        kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        producer = new TransactionKafkaProducer(kafkaTemplate, "cashflow-transactions");
    }

    @Test
    void startAudit_validRequest_returnsAcceptedImmediatelyAndPublishesAsynchronously() throws Exception {
        CountDownLatch publishedLatch = new CountDownLatch(1);
        Executor trackingExecutor = task -> CompletableFuture.runAsync(() -> {
            task.run();
            publishedLatch.countDown();
        });

        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, trackingExecutor
        );

        // Even a 100-char batchName must work cleanly with generator's <= 60-char runPrefix!
        String longBatchName = "B".repeat(100);
        AuditStartResponse response = service.startAudit(longBatchName, 50);

        assertThat(response.batchName()).isEqualTo(longBatchName);
        assertThat(response.status()).isEqualTo(BatchStatus.RUNNING);
        assertThat(response.expectedTransactions()).isEqualTo(50);
        assertThat(response.startedAt()).isNotNull();

        assertThat(publishedLatch.await(10, TimeUnit.SECONDS)).isTrue();
        verify(kafkaTemplate, times(50)).send(anyString(), anyString(), any(TransactionEvent.class));
        verify(kafkaTemplate, times(1)).flush();
    }

    @Test
    void startAudit_whenAlreadyRunning_throwsBatchAlreadyRunningExceptionWithoutReloadingOrResetting() {
        Executor noopExecutor = task -> {};
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, noopExecutor
        );

        service.startAudit("BATCH-1", 100);

        assertThatThrownBy(() -> service.startAudit("BATCH-2", 100))
                .isInstanceOf(BatchAlreadyRunningException.class);
        // findAll() called ONLY once (for BATCH-1), never for rejected BATCH-2
        verify(limitConfigRepository, times(1)).findAll();
    }

    @Test
    void startAudit_whenConfigReloadFails_transitionsBatchToFailedSoRetrySucceeds() {
        when(limitConfigRepository.findAll())
                .thenThrow(new DataAccessResourceFailureException("SQL Server unavailable"))
                .thenReturn(List.of(cfg(RuleCode.SINGLE_LIMIT, "1000000000.00")));

        Executor noopExecutor = task -> {};
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, noopExecutor
        );

        assertThatThrownBy(() -> service.startAudit("BATCH-FAIL", 50))
                .isInstanceOf(DataAccessResourceFailureException.class);

        AuditStatusResponse failedStatus = service.getStatus();
        assertThat(failedStatus.status()).isEqualTo(BatchStatus.FAILED);
        assertThat(failedStatus.failureReason()).contains("SQL Server unavailable");

        // Subsequent start must succeed (not stuck in RUNNING)
        AuditStartResponse retryResponse = service.startAudit("BATCH-OK", 50);
        assertThat(retryResponse.status()).isEqualTo(BatchStatus.RUNNING);
    }

    @Test
    void startAudit_whenAsyncKafkaFlushFails_transitionsBatchToFailedInsteadOfHanging() {
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker down")));

        Executor directExecutor = Runnable::run;
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, directExecutor
        );

        service.startAudit("BATCH-KAFKA-ERR", 10);

        AuditStatusResponse status = service.getStatus();
        assertThat(status.status()).isEqualTo(BatchStatus.FAILED);
        assertThat(status.failureReason()).contains("Kafka publish failed");
    }

    @Test
    void startAudit_whenExecutorRejectsTask_transitionsBatchToFailed() {
        Executor rejectingExecutor = task -> {
            throw new RejectedExecutionException("Queue full");
        };
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, rejectingExecutor
        );

        assertThatThrownBy(() -> service.startAudit("BATCH-REJ", 10))
                .isInstanceOf(RejectedExecutionException.class);

        assertThat(service.getStatus().status()).isEqualTo(BatchStatus.FAILED);
        verify(kafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    @Test
    void multiBatchEndToEnd_run1AndRun2ProduceIdenticalAccurateResults() {
        // Wire producer directly into TransactionProcessor (simulating Kafka transport)
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenAnswer(inv -> {
            TransactionEvent ev = inv.getArgument(2);
            transactionProcessor.processBatch(List.of(ev));
            return CompletableFuture.completedFuture(mock(SendResult.class));
        });

        Executor directExecutor = Runnable::run;
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, directExecutor
        );

        // Run #1
        service.startAudit("BATCH-RUN-1", 100);
        AuditStatusResponse run1 = service.getStatus();
        assertThat(run1.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(run1.processedCount()).isEqualTo(100);
        assertThat(run1.alertCount()).isEqualTo(5); // ACC_TEST_SINGLE (SINGLE+SLIDING), SLIDING, CUMULATIVE, MULE

        // Run #2 must reset cleanly and match Run #1 identically
        service.startAudit("BATCH-RUN-2", 100);
        AuditStatusResponse run2 = service.getStatus();
        assertThat(run2.status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(run2.processedCount()).isEqualTo(100);
        assertThat(run2.alertCount()).isEqualTo(run1.alertCount());
    }

    @Test
    void getAndReloadConfigs_returnsMappedDtos() {
        Executor noopExecutor = task -> {};
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, noopExecutor
        );

        List<LimitConfigResponse> reloaded = service.reloadConfigs();
        assertThat(reloaded).hasSize(4);
        assertThat(service.getActiveConfigs()).hasSize(4);
    }

    @Test
    void startAudit_whenBatchMarkedFailedMidStream_abortsProducerImmediatelyAndSkipsFlush() {
        AtomicInteger sentCount = new AtomicInteger(0);
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenAnswer(inv -> {
            if (sentCount.incrementAndGet() == 3) {
                long activeGen = batchStateManager.getActiveBatch().generation();
                batchStateManager.markFailed(activeGen, "SQL Server outage during alert insert");
            }
            return CompletableFuture.completedFuture(mock(SendResult.class));
        });

        Executor directExecutor = Runnable::run;
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, directExecutor
        );

        service.startAudit("BATCH-ABORT", 100);

        // Must stop immediately after event #3 when batch transitions to FAILED, and skip flush()
        assertThat(sentCount.get()).isEqualTo(3);
        verify(kafkaTemplate, times(3)).send(anyString(), anyString(), any(TransactionEvent.class));
        verify(kafkaTemplate, never()).flush();
        assertThat(service.getStatus().status()).isEqualTo(BatchStatus.FAILED);
        assertThat(service.getStatus().failureReason()).isEqualTo("SQL Server outage during alert insert");
    }

    @Test
    void startAudit_whilePriorProducerTaskIsStillUnwinding_throwsConflictUntilExited() throws Exception {
        CountDownLatch inSend = new CountDownLatch(1);
        CountDownLatch releaseSend = new CountDownLatch(1);
        CountDownLatch workerDone = new CountDownLatch(1);

        when(kafkaTemplate.send(anyString(), anyString(), any())).thenAnswer(inv -> {
            inSend.countDown();
            releaseSend.await(5, TimeUnit.SECONDS);
            return CompletableFuture.completedFuture(mock(SendResult.class));
        });

        Executor asyncExecutor = task -> CompletableFuture.runAsync(() -> {
            try {
                task.run();
            } finally {
                workerDone.countDown();
            }
        });
        AuditOrchestrationService service = new AuditOrchestrationService(
                batchStateManager, ruleConfigCache, transactionProcessor, generator, producer, asyncExecutor
        );

        service.startAudit("BATCH-1", 50);
        assertThat(inSend.await(5, TimeUnit.SECONDS)).isTrue();

        // Mark batch 1 FAILED while its producer thread is still blocked in send()
        long gen1 = batchStateManager.getActiveBatch().generation();
        batchStateManager.markFailed(gen1, "Consumer DB failure");

        // Starting batch 2 while batch 1's producer is still exiting MUST fail with 409 Conflict
        assertThatThrownBy(() -> service.startAudit("BATCH-2", 10))
                .isInstanceOf(BatchAlreadyRunningException.class);

        // Once batch 1's producer unblocks and exits, batch 2 can start cleanly
        releaseSend.countDown();
        assertThat(workerDone.await(5, TimeUnit.SECONDS)).isTrue();

        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        AuditStartResponse batch2 = service.startAudit("BATCH-2", 10);
        assertThat(batch2.status()).isEqualTo(BatchStatus.RUNNING);
    }

    private LimitConfig cfg(RuleCode code, String threshold) {
        return LimitConfig.builder()
                .ruleCode(code)
                .thresholdAmount(new BigDecimal(threshold))
                .enabled(true)
                .description("Rule " + code)
                .updatedAt(LocalDateTime.now())
                .build();
    }
}
