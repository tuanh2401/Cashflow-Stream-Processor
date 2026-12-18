package com.cashflow.v3.api;

import com.cashflow.v3.api.dto.ApiErrorResponse;
import com.cashflow.v3.api.dto.AuditStartRequest;
import com.cashflow.v3.api.dto.AuditStartResponse;
import com.cashflow.v3.api.dto.AuditStatusResponse;
import com.cashflow.v3.api.dto.LimitConfigResponse;
import com.cashflow.v3.processor.AuditOrchestrationService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(value = "/api/v3/audit", produces = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "Audit Engine", description = "Điều phối hậu kiểm giao dịch giá trị lớn (HVT) và quản lý cấu hình ngưỡng AML")
public class AuditController {

    private final AuditOrchestrationService orchestrationService;

    public AuditController(AuditOrchestrationService orchestrationService) {
        if (orchestrationService == null) {
            throw new IllegalArgumentException("orchestrationService must not be null");
        }
        this.orchestrationService = orchestrationService;
    }

    @Operation(
            summary = "Kích hoạt đợt hậu kiểm giao dịch mới",
            description = "Khóa trạng thái RUNNING nguyên tử, reload cấu hình AML, reset state và đẩy luồng giao dịch bất đồng bộ vào Kafka."
    )
    @ApiResponses({
            @ApiResponse(responseCode = "202", description = "Đã tiếp nhận và bắt đầu chạy bất đồng bộ",
                    content = @Content(schema = @Schema(implementation = AuditStartResponse.class))),
            @ApiResponse(responseCode = "400", description = "Payload sai validation hoặc JSON không hợp lệ",
                    content = @Content(schema = @Schema(implementation = ApiErrorResponse.class))),
            @ApiResponse(responseCode = "409", description = "Đang có đợt hậu kiểm RUNNING",
                    content = @Content(schema = @Schema(implementation = ApiErrorResponse.class)))
    })
    @PostMapping("/start")
    public ResponseEntity<AuditStartResponse> startAudit(
            @Valid @RequestBody(required = false) AuditStartRequest request
    ) {
        AuditStartRequest effective = request != null ? request : new AuditStartRequest();
        AuditStartResponse response = orchestrationService.startAudit(
                effective.getBatchName(),
                effective.getTotalTransactions()
        );
        return ResponseEntity.accepted().body(response);
    }

    @Operation(
            summary = "Xem tiến độ và kết quả đợt hậu kiểm",
            description = "Trả về trạng thái hiện tại (IDLE / RUNNING / COMPLETED / FAILED), số lượng đã xử lý, số cảnh báo, thời gian chạy và TPS."
    )
    @ApiResponse(responseCode = "200", description = "Trạng thái đợt hậu kiểm hiện tại/gần nhất")
    @GetMapping("/status")
    public ResponseEntity<AuditStatusResponse> getStatus() {
        return ResponseEntity.ok(orchestrationService.getStatus());
    }

    @Operation(
            summary = "Xem cấu hình ngưỡng AML đang áp dụng trên RAM",
            description = "Trả danh sách ngưỡng từ RuleConfigCache (hot-path zero-DB-query)."
    )
    @ApiResponse(responseCode = "200", description = "Danh sách cấu hình luật AML đang hoạt động")
    @GetMapping("/config")
    public ResponseEntity<List<LimitConfigResponse>> getConfig() {
        return ResponseEntity.ok(orchestrationService.getActiveConfigs());
    }

    @Operation(
            summary = "Reload nóng cấu hình ngưỡng AML từ SQL Server",
            description = "Đọc lại bảng dbo.LIMIT_CONFIG và cập nhật nguyên tử vào RAM cache không làm gián đoạn luồng xử lý."
    )
    @ApiResponse(responseCode = "200", description = "Danh sách cấu hình mới sau khi reload")
    @PostMapping("/config/reload")
    public ResponseEntity<List<LimitConfigResponse>> reloadConfig() {
        return ResponseEntity.ok(orchestrationService.reloadConfigs());
    }
}
