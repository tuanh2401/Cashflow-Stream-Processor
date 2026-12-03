package com.cashflow.v2.service;

import com.cashflow.v2.domain.model.Direction;
import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.messaging.TransactionKafkaProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Streams mock transactions directly to Kafka without holding the full dataset in RAM.
 * Plants deterministic sample violations for all 4 AML rules within [08:00:00, 09:00:00].
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MockTransactionGenerator {

    private static final int NORMAL_ACCOUNT_POOL = 10_000;
    private static final int WINDOW_DURATION_SECONDS = 3600;

    private final TransactionKafkaProducer producer;
    private final BatchStateManager batchStateManager;
    private final TransactionProcessor transactionProcessor;

    @Async("auditProducerExecutor")
    public void generateAndPublishAsync(String batchName, long totalTransactions) {
        try {
            generateAndPublish(batchName, totalTransactions);
        } catch (Exception ex) {
            log.error("Failed while generating batch [{}]", batchName, ex);
            batchStateManager.markFailed();
        }
    }

    public long generateAndPublish(String batchName, long totalTransactions) {
        long startMs = System.currentTimeMillis();
        LocalDateTime windowStart = LocalDateTime.of(LocalDate.now(), LocalTime.of(8, 0, 0));
        long sent = 0;

        // 1. Plant deterministic violations for all 4 AML rules (20 transactions total)
        if (totalTransactions >= 20) {
            sent += plantRuleViolationSamples(batchName, windowStart);
        }

        // 2. Stream remaining normal transactions chronologically without keeping them in RAM
        long remaining = Math.max(0, totalTransactions - sent);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (long i = 0; i < remaining; i++) {
            long offsetSeconds = remaining > 1 ? (i * WINDOW_DURATION_SECONDS) / remaining : 0;
            String accountId = "ACC-" + String.format("%05d", (i % NORMAL_ACCOUNT_POOL) + 1);
            BigDecimal amount = BigDecimal.valueOf(random.nextLong(100_000L, 5_000_000L));
            Direction direction = (i % 2 == 0) ? Direction.IN : Direction.OUT;

            TransactionEvent event = new TransactionEvent(
                    batchName + "-TX-" + (sent + 1),
                    accountId,
                    amount,
                    windowStart.plusSeconds(offsetSeconds),
                    "VND",
                    direction
            );
            producer.send(event);
            sent++;
        }

        producer.flush();
        batchStateManager.markProducerCompleted(sent);
        transactionProcessor.checkAndFinalizeBatch();

        log.info("Finished publishing {} mock transactions for batch [{}] in {} ms",
                sent, batchName, System.currentTimeMillis() - startMs);
        return sent;
    }

    private long plantRuleViolationSamples(String batchName, LocalDateTime base) {
        long count = 0;

        // Rule 1: SINGLE_LIMIT (1 OUT > 1B VND)
        producer.send(new TransactionEvent(
                batchName + "-SAMPLE-SINGLE-1", "ACC-VIOLATION-SINGLE",
                new BigDecimal("1500000000.00"), base.plusMinutes(5), "VND", Direction.OUT
        ));
        count++;

        // Rule 2: SLIDING_LIMIT (3 OUT * 300M = 900M > 800M within 30s)
        for (int i = 0; i < 3; i++) {
            producer.send(new TransactionEvent(
                    batchName + "-SAMPLE-SLIDING-" + (i + 1), "ACC-VIOLATION-SLIDING",
                    new BigDecimal("300000000.00"), base.plusMinutes(10).plusSeconds(i * 15L), "VND", Direction.OUT
            ));
            count++;
        }

        // Rule 3: CUMULATIVE_LIMIT (7 OUT * 750M = 5.25B > 5B, spaced 5 min apart)
        for (int i = 0; i < 7; i++) {
            producer.send(new TransactionEvent(
                    batchName + "-SAMPLE-CUMULATIVE-" + (i + 1), "ACC-VIOLATION-CUMULATIVE",
                    new BigDecimal("750000000.00"), base.plusMinutes(5L + i * 5L), "VND", Direction.OUT
            ));
            count++;
        }

        // Rule 4: MULE_ACCOUNT (IN = 6B, OUT = 8 * 700M = 5.6B >= 5B, OUT/IN = 93.33% >= 90%)
        producer.send(new TransactionEvent(
                batchName + "-SAMPLE-MULE-IN-1", "ACC-VIOLATION-MULE",
                new BigDecimal("6000000000.00"), base.plusMinutes(15), "VND", Direction.IN
        ));
        count++;
        for (int i = 0; i < 8; i++) {
            producer.send(new TransactionEvent(
                    batchName + "-SAMPLE-MULE-OUT-" + (i + 1), "ACC-VIOLATION-MULE",
                    new BigDecimal("700000000.00"), base.plusMinutes(17L + i * 2L), "VND", Direction.OUT
            ));
            count++;
        }

        return count;
    }
}
