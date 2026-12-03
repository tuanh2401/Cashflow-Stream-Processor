package com.cashflow.v2.api;

import com.cashflow.v2.api.dto.AuditStartRequest;
import com.cashflow.v2.api.dto.AuditStatusResponse;
import com.cashflow.v2.config.RuleConfigCache;
import com.cashflow.v2.domain.model.AuditLog;
import com.cashflow.v2.service.BatchStateManager;
import com.cashflow.v2.service.MockTransactionGenerator;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Asynchronous REST API to trigger and monitor HVT post-audit batches.
 */
@Tag(name = "HVT Post-Audit API", description = "Kích hoạt và theo dõi đợt hậu kiểm 1.000.000 giao dịch AML")
@RestController
@RequestMapping("/api/v1/audit")
public class AuditController {

    private static final DateTimeFormatter BATCH_TS_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

    private final RuleConfigCache ruleConfigCache;
    private final BatchStateManager batchStateManager;
    private final MockTransactionGenerator mockTransactionGenerator;
    private final long defaultTotalTransactions;

    public AuditController(
            RuleConfigCache ruleConfigCache,
            BatchStateManager batchStateManager,
            MockTransactionGenerator mockTransactionGenerator,
            @Value("${audit.mock.total-transactions:1000000}") long defaultTotalTransactions
    ) {
        this.ruleConfigCache = ruleConfigCache;
        this.batchStateManager = batchStateManager;
        this.mockTransactionGenerator = mockTransactionGenerator;
        this.defaultTotalTransactions = defaultTotalTransactions;
    }

    @Operation(summary = "Kích hoạt đợt hậu kiểm mới (bất đồng bộ)",
            description = "Reset trạng thái đợt cũ, reload cấu hình LIMIT_CONFIG và đẩy giao dịch vào Kafka. Trả HTTP 202 Accepted ngay lập tức.")
    @PostMapping("/start")
    public ResponseEntity<AuditStatusResponse> startAudit(@RequestBody(required = false) AuditStartRequest request) {
        String batchName = (request != null && request.batchName() != null && !request.batchName().isBlank())
                ? request.batchName().trim()
                : "HVT-" + LocalDateTime.now().format(BATCH_TS_FORMAT);
        long totalTx = (request != null && request.totalTransactions() != null && request.totalTransactions() > 0)
                ? request.totalTransactions()
                : defaultTotalTransactions;

        ruleConfigCache.reload();
        batchStateManager.resetForNewBatch(batchName, totalTx);
        mockTransactionGenerator.generateAndPublishAsync(batchName, totalTx);

        return ResponseEntity.accepted().body(buildStatusResponse());
    }

    @Operation(summary = "Xem tiến độ và kết quả đợt hậu kiểm hiện tại")
    @GetMapping("/status")
    public ResponseEntity<AuditStatusResponse> getStatus() {
        return ResponseEntity.ok(buildStatusResponse());
    }

    private AuditStatusResponse buildStatusResponse() {
        AuditLog latest = batchStateManager.getLatestAuditLog();
        return new AuditStatusResponse(
                batchStateManager.getBatchName(),
                batchStateManager.getStatus(),
                batchStateManager.getExpectedCount(),
                batchStateManager.getProcessedCount(),
                batchStateManager.getSkippedOutOfWindowCount(),
                batchStateManager.getDuplicateCount(),
                batchStateManager.getAlertCount(),
                batchStateManager.isProducerCompleted(),
                latest != null ? latest.getExecutionTimeMs() : null,
                latest != null ? latest.getTps() : null
        );
    }
}
