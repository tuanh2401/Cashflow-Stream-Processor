package com.cashflow.api.dto;

import com.cashflow.domain.DomainConstraints;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@Schema(description = "Yêu cầu kích hoạt một đợt hậu kiểm giao dịch mới")
public class AuditStartRequest {

    public static final String DEFAULT_BATCH_NAME = "HVT-AUDIT-BATCH";
    public static final long DEFAULT_TOTAL_TRANSACTIONS = 1_000_000L;
    public static final long MAX_TOTAL_TRANSACTIONS = 5_000_000L;

    @Schema(description = "Tên đợt hậu kiểm (tối đa 100 ký tự)", example = "HVT-SHIFT-08H", defaultValue = DEFAULT_BATCH_NAME)
    @NotBlank(message = "batchName must not be blank")
    @Size(max = DomainConstraints.MAX_BATCH_NAME_LENGTH,
            message = "batchName must be at most " + DomainConstraints.MAX_BATCH_NAME_LENGTH + " characters")
    private String batchName = DEFAULT_BATCH_NAME;

    @Schema(description = "Tổng số giao dịch cần sinh và đẩy qua Kafka (1 đến 5.000.000)", example = "1000000", defaultValue = "1000000")
    @NotNull(message = "totalTransactions must not be null")
    @Min(value = 1, message = "totalTransactions must be at least 1")
    @Max(value = MAX_TOTAL_TRANSACTIONS, message = "totalTransactions must not exceed 5,000,000")
    private Long totalTransactions = DEFAULT_TOTAL_TRANSACTIONS;
}
