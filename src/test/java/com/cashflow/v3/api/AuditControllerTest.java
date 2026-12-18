package com.cashflow.v3.api;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.cashflow.v3.api.dto.AuditStartResponse;
import com.cashflow.v3.api.dto.AuditStatusResponse;
import com.cashflow.v3.api.dto.LimitConfigResponse;
import com.cashflow.v3.domain.RuleCode;
import com.cashflow.v3.processor.AuditOrchestrationService;
import com.cashflow.v3.processor.BatchAlreadyRunningException;
import com.cashflow.v3.processor.BatchStatus;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(AuditController.class)
@Import(GlobalExceptionHandler.class)
class AuditControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private AuditOrchestrationService orchestrationService;

    @Test
    void startAudit_validPayload_returns202Accepted() throws Exception {
        LocalDateTime now = LocalDateTime.of(2026, 12, 15, 8, 0, 0);
        when(orchestrationService.startAudit("SHIFT-08H", 1_000_000L))
                .thenReturn(new AuditStartResponse("SHIFT-08H", BatchStatus.RUNNING, 1_000_000L, now));

        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "SHIFT-08H", "totalTransactions": 1000000}
                                """))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.batchName").value("SHIFT-08H"))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.expectedTransactions").value(1000000));
    }

    @Test
    void startAudit_emptyJsonBody_appliesDefaultsAndReturns202Accepted() throws Exception {
        LocalDateTime now = LocalDateTime.of(2026, 12, 15, 8, 0, 0);
        when(orchestrationService.startAudit("HVT-AUDIT-BATCH", 1_000_000L))
                .thenReturn(new AuditStartResponse("HVT-AUDIT-BATCH", BatchStatus.RUNNING, 1_000_000L, now));

        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.batchName").value("HVT-AUDIT-BATCH"))
                .andExpect(jsonPath("$.expectedTransactions").value(1000000));
    }

    @Test
    void startAudit_alreadyRunning_returns409Conflict() throws Exception {
        when(orchestrationService.startAudit(anyString(), anyLong()))
                .thenThrow(new BatchAlreadyRunningException("Audit batch 'SHIFT-08H' is already RUNNING"));

        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "SHIFT-08H-DUP", "totalTransactions": 1000}
                                """))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409))
                .andExpect(jsonPath("$.error").value("Conflict"))
                .andExpect(jsonPath("$.message").value("Audit batch 'SHIFT-08H' is already RUNNING"));
    }

    @Test
    void startAudit_invalidValidationConstraints_returns400BadRequestWithFieldErrors() throws Exception {
        // totalTransactions <= 0
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "B1", "totalTransactions": 0}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.fieldErrors.totalTransactions").exists());

        // totalTransactions > max (5,000,000)
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "B1", "totalTransactions": 5000001}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.totalTransactions").exists());

        // blank batchName
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"batchName": "   ", "totalTransactions": 100}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.batchName").exists());

        // batchName > 100 chars
        String tooLong = "X".repeat(101);
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"batchName\": \"" + tooLong + "\", \"totalTransactions\": 100}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.batchName").exists());

        verify(orchestrationService, never()).startAudit(anyString(), anyLong());
    }

    @Test
    void startAudit_malformedJson_returns400BadRequest() throws Exception {
        mockMvc.perform(post("/api/v3/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{invalid-json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.error").value("Bad Request"));

        verify(orchestrationService, never()).startAudit(anyString(), anyLong());
    }

    @Test
    void getStatus_returns200WithBatchSnapshot() throws Exception {
        when(orchestrationService.getStatus()).thenReturn(new AuditStatusResponse(
                BatchStatus.COMPLETED, "SHIFT-08H", 1_000_000L, 1_000_000L, 1_000_000L, 0L, 5L,
                15_000L, new BigDecimal("66666.67"),
                LocalDateTime.of(2026, 12, 15, 8, 0, 0),
                LocalDateTime.of(2026, 12, 15, 8, 0, 15),
                null
        ));

        mockMvc.perform(get("/api/v3/audit/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.processedCount").value(1000000))
                .andExpect(jsonPath("$.alertCount").value(5));
    }

    @Test
    void getAndReloadConfig_return200WithConfigList() throws Exception {
        LimitConfigResponse cfg = new LimitConfigResponse(
                RuleCode.SINGLE_LIMIT, new BigDecimal("1000000000.00"), true, "Single limit",
                LocalDateTime.of(2026, 12, 15, 8, 0, 0)
        );
        when(orchestrationService.getActiveConfigs()).thenReturn(List.of(cfg));
        when(orchestrationService.reloadConfigs()).thenReturn(List.of(cfg));

        mockMvc.perform(get("/api/v3/audit/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].ruleCode").value("SINGLE_LIMIT"));

        mockMvc.perform(post("/api/v3/audit/config/reload"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].ruleCode").value("SINGLE_LIMIT"));
    }
}
