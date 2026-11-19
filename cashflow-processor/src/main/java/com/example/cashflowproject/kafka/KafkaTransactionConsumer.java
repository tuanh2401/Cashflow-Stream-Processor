package com.example.cashflowproject.kafka;

import com.example.cashflowproject.entity.AuditLog;
import com.example.cashflowproject.model.TransactionEvent;
import com.example.cashflowproject.processor.CashFlowProcessor;
import com.example.cashflowproject.repository.AuditLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Service
@Slf4j
@RequiredArgsConstructor
public class KafkaTransactionConsumer {

    private final CashFlowProcessor cashFlowProcessor;
    private final AuditLogRepository auditLogRepository;

    private final AtomicInteger receivedCount = new AtomicInteger(0);
    private final AtomicLong startTime = new AtomicLong(0);
    private final AtomicInteger targetCount = new AtomicInteger(1_000_000);
    private final AtomicBoolean finished = new AtomicBoolean(false);

    //Chuẩn bị đợt test mới (reset bộ đếm và thời gian)
    public void prepareNewBatch(int expectedCount) {
        receivedCount.set(0);
        startTime.set(System.currentTimeMillis());
        targetCount.set(expectedCount);
        finished.set(false);
        log.info("[Kafka Consumer] Sẵn sàng đón nhận đợt kiểm tra: {} giao dịch!", expectedCount);
    }

    @KafkaListener(
            topics = KafkaTransactionProducer.TOPIC_NAME,
            groupId = "cashflow-processor-group",
            concurrency = "4"
    )
    public void consume(TransactionEvent event) {
        // Ghi nhận thời điểm bắt đầu từ message đầu tiên
        startTime.compareAndSet(0, System.currentTimeMillis());

        cashFlowProcessor.processTransaction(event);

        int count = receivedCount.incrementAndGet();

        // Báo tiến độ mỗi 100.000 giao dịch
        int step = (targetCount.get() >= 100_000) ? 100_000 : 10_000;
        if (count % step == 0) {
            log.info("[Kafka Consumer] Đã nhận và xử lý {} / {} giao dịch từ Kafka...", count, targetCount.get());
        }

        // Khi đạt đủ số lượng mục tiêu -> in bảng tổng kết và lưu DB
        if (count >= targetCount.get() && finished.compareAndSet(false, true)) {
            printSummaryAndSaveAudit(count);
        }
    }

    private void printSummaryAndSaveAudit(int totalTransactions) {
        long executionTimeMs = System.currentTimeMillis() - startTime.get();
        if (executionTimeMs <= 0) executionTimeMs = 1;
        double durationSeconds = (double) executionTimeMs / 1000.0;
        BigDecimal tps = BigDecimal.valueOf(totalTransactions)
                .divide(BigDecimal.valueOf(durationSeconds), 2, RoundingMode.HALF_UP);

        log.info("==================================================================");
        log.info("       KẾT QUẢ HẬU KIỂM DÒNG TIỀN (STREAMING QUA KAFKA)");
        log.info("==================================================================");
        log.info("  * Nguồn dữ liệu                : Apache Kafka (4 Partitions)");
        log.info("  * Tổng số giao dịch đã xử lý   : {} giao dịch", totalTransactions);
        log.info("  * Số tài khoản quản lý trên RAM: {} tài khoản", cashFlowProcessor.getAccountCount());
        log.info("  * TỔNG SỐ VỤ VI PHẠM TÓM ĐƯỢC  : {} vụ", cashFlowProcessor.getViolationCount());
        log.info("    --------------------------------------------------------------");
        log.info("    - Vượt hạn mức đơn (SINGLE_LIMIT > 1 tỷ)    : {} vụ", cashFlowProcessor.getViolationCountByRule("SINGLE_LIMIT"));
        log.info("    - Rút dồn dập 60s (SLIDING_LIMIT > 800tr)  : {} vụ", cashFlowProcessor.getViolationCountByRule("SLIDING_LIMIT"));
        log.info("    - Lũy kế ca 1h (CUMULATIVE_LIMIT > 5 tỷ)    : {} vụ", cashFlowProcessor.getViolationCountByRule("CUMULATIVE_LIMIT"));
        log.info("    - Tài khoản rửa tiền (MULE_ACCOUNT)         : {} vụ", cashFlowProcessor.getViolationCountByRule("MULE_ACCOUNT"));
        log.info("    --------------------------------------------------------------");
        log.info("  * Thời gian hoàn thành         : {} ms ({} giây)", executionTimeMs, durationSeconds);
        log.info("  * Tốc độ xử lý (THROUGHPUT)     : {} TPS", tps);
        log.info("==================================================================");

        AuditLog auditLog = AuditLog.builder()
                .batchName("KAFKA_STREAMING_" + totalTransactions)
                .totalTransactions(totalTransactions)
                .totalViolations(cashFlowProcessor.getViolationCount())
                .executionTimeMs(executionTimeMs)
                .throughputTps(tps)
                .status("SUCCESS")
                .build();

        auditLogRepository.save(auditLog);
        log.info(">>> [Kafka] Đã lưu kết quả kiểm toán vào AUDIT_LOG trong SQL Server thành công!");
    }
}
