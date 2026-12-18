package com.cashflow.v3.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.containsString;

import com.cashflow.v3.api.dto.AuditStartResponse;
import com.cashflow.v3.config.AsyncConfig;
import com.cashflow.v3.config.RuleConfigCache;
import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.generator.MockTransactionGenerator;
import com.cashflow.v3.messaging.TransactionKafkaProducer;
import com.cashflow.v3.processor.AuditOrchestrationService;
import com.cashflow.v3.processor.BatchAlreadyRunningException;
import com.cashflow.v3.processor.BatchStateManager;
import com.cashflow.v3.processor.BatchStatus;
import com.cashflow.v3.processor.TransactionProcessor;
import com.cashflow.v3.repository.AlertEventBatchRepository;
import com.cashflow.v3.repository.AuditLogRepository;
import com.cashflow.v3.repository.LimitConfigRepository;
import com.cashflow.v3.rule.RuleEngine;
import com.cashflow.v3.state.BoundedIdempotencyStore;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(AuditController.class)
@Import(GlobalExceptionHandler.class)
class Phase6ApiAndOrchestrationBreakTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private AuditOrchestrationService orchestrationService;

    @Test
    void startAudit_missingBody_appliesDefaultsAndReturns202Accepted() throws Exception {
        LocalDateTime now = LocalDateTime.of(2026, 12, 15, 8, 0, 0);
        when(orchestrationService.startAudit("HVT-AUDIT-BATCH", 1_000_000L))
                .thenReturn(new AuditStartResponse("HVT-AUDIT-BATCH", BatchStatus.RUNNING, 1_000_000L, now));

        mockMvc.perform(post("/api/v3/audit/start"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.batchName").value("HVT-AUDIT-BATCH"))
                .andExpect(jsonPath("$.expectedTransactions").value(1000000));
    }

    @Test
    void startAudit_explicitNullsNegativeOrWrongType_returns400BadRequest() throws Exception {
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": null, "totalTransactions": 100}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.batchName").exists());

        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "B1", "totalTransactions": null}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.totalTransactions").exists());

        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "B1", "totalTransactions": -50}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.totalTransactions").exists());

        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "B1", "totalTransactions": "not-a-number"}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        verify(orchestrationService, never()).startAudit(anyString(), anyLong());
    }

    @Test
    void startAudit_unexpectedInternalException_returnsSanitized500WithoutLeakingSecrets() throws Exception {
        when(orchestrationService.startAudit(anyString(), anyLong()))
                .thenThrow(new DataAccessResourceFailureException("Login failed for user 'secret_admin' on SQL2025"));

        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "B1", "totalTransactions": 100}
                                """))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.status").value(500))
                .andExpect(jsonPath("$.message").value("Internal server error"));
    }

    @Test
    void orchestrationService_eightConcurrentStartCalls_strictlyOneStartsAndSevenConflict() throws Exception {
        LimitConfigRepository limitRepo = mock(LimitConfigRepository.class);
        when(limitRepo.findAll()).thenReturn(List.of(LimitConfig.builder()
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .thresholdAmount(new BigDecimal("1000000000.00"))
                .enabled(true)
                .updatedAt(LocalDateTime.now())
                .build()));
        RuleConfigCache cache = new RuleConfigCache(limitRepo);
        BatchStateManager stateManager = new BatchStateManager(mock(AuditLogRepository.class));
        TransactionProcessor processor = new TransactionProcessor(
                stateManager,
                new BoundedIdempotencyStore(1_000),
                new RuleEngine(List.of(), cache),
                mock(AlertEventBatchRepository.class),
                "08:00:00", "09:00:00", 60, 1_000, 100
        );
        @SuppressWarnings("unchecked")
        TransactionKafkaProducer producer = new TransactionKafkaProducer(mock(KafkaTemplate.class), "cashflow-transactions");
        Executor noopExecutor = task -> {};
        AuditOrchestrationService service = new AuditOrchestrationService(
                stateManager, cache, processor, new MockTransactionGenerator(), producer, noopExecutor
        );

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger started = new AtomicInteger(0);
        AtomicInteger conflicts = new AtomicInteger(0);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        go.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    try {
                        service.startAudit("RACE-" + idx, 50);
                        started.incrementAndGet();
                    } catch (BatchAlreadyRunningException ex) {
                        conflicts.incrementAndGet();
                    }
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(started.get()).isEqualTo(1);
        assertThat(conflicts.get()).isEqualTo(threads - 1);
        verify(limitRepo, times(1)).findAll();
    }

    @Test
    void asyncConfig_createsBoundedAuditTaskExecutor() throws Exception {
        AsyncConfig asyncConfig = new AsyncConfig();
        Executor executor = asyncConfig.auditTaskExecutor();
        assertThat(executor).isInstanceOf(ThreadPoolTaskExecutor.class);

        ThreadPoolTaskExecutor taskExecutor = (ThreadPoolTaskExecutor) executor;
        try {
            CountDownLatch ran = new CountDownLatch(1);
            taskExecutor.execute(ran::countDown);
            assertThat(ran.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(taskExecutor.getThreadNamePrefix()).isEqualTo("audit-producer-");
            assertThat(taskExecutor.getCorePoolSize()).isEqualTo(1);
            assertThat(taskExecutor.getMaxPoolSize()).isEqualTo(1);
        } finally {
            taskExecutor.shutdown();
        }
    }

    @Test
    void mvcProtocolErrors_returnProper4xxStatusesInsteadOf500() throws Exception {
        // 405 Method Not Allowed
        mockMvc.perform(get("/api/v3/audit/start"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.status").value(405));

        // 415 Unsupported Media Type
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("plain text"))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.status").value(415));

        // 404 Not Found
        mockMvc.perform(get("/api/v3/audit/nonexistent-endpoint"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404));

        // 406 Not Acceptable — rejected before invoking orchestrationService
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .accept(MediaType.APPLICATION_XML)
                        .content("{}"))
                .andExpect(status().isNotAcceptable());

        verify(orchestrationService, never()).startAudit(anyString(), anyLong());
    }

    @Test
    void internalIllegalArgumentException_returnsSanitized500WithoutLeakingInternalDetails() throws Exception {
        when(orchestrationService.reloadConfigs())
                .thenThrow(new IllegalArgumentException("No enum constant com.cashflow.v3.domain.RuleCode.INVALID"));

        mockMvc.perform(post("/api/v3/audit/config/reload"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.status").value(500))
                .andExpect(jsonPath("$.message").value("Internal server error"))
                .andExpect(content().string(not(containsString("RuleCode"))))
                .andExpect(content().string(not(containsString("INVALID"))));
    }
}
