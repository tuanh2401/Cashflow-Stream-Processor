package com.cashflow.v2.api;

import com.cashflow.v2.config.RuleConfigCache;
import com.cashflow.v2.service.BatchStateManager;
import com.cashflow.v2.service.MockTransactionGenerator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class AuditControllerTest {

    @Mock
    private RuleConfigCache ruleConfigCache;
    @Mock
    private MockTransactionGenerator mockTransactionGenerator;

    private BatchStateManager batchStateManager;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        batchStateManager = new BatchStateManager(10_000);
        AuditController controller = new AuditController(
                ruleConfigCache, batchStateManager, mockTransactionGenerator, 1_000_000L
        );
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    void shouldReturnAcceptedImmediatelyWhenStartingAuditBatch() throws Exception {
        mockMvc.perform(post("/api/v1/audit/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"batchName\":\"BATCH-API-1\",\"totalTransactions\":50000}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.batchName").value("BATCH-API-1"))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.expectedCount").value(50000));

        verify(ruleConfigCache).reload();
        verify(mockTransactionGenerator).generateAndPublishAsync("BATCH-API-1", 50000L);
    }

    @Test
    void shouldReturnCurrentAuditStatus() throws Exception {
        batchStateManager.resetForNewBatch("BATCH-STATUS", 1000);

        mockMvc.perform(get("/api/v1/audit/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.batchName").value("BATCH-STATUS"))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.expectedCount").value(1000));
    }
}
