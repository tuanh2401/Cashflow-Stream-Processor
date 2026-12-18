package com.cashflow.v3.generator;

import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.TransactionEvent;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import org.springframework.stereotype.Component;

@Component
public class MockTransactionGenerator {

    private static final String CURRENCY_VND = "VND";
    private static final int NORMAL_ACCOUNT_POOL_SIZE = 50_000;
    private static final int SHIFT_DURATION_SECONDS = 3_600;
    private static final int MAX_PREFIX_LENGTH = 60;
    private static final long MIN_NORMAL_AMOUNT = 100_000L;
    private static final long MAX_NORMAL_AMOUNT = 5_000_000L;

    private static final BigDecimal SINGLE_VIOLATION_AMOUNT = new BigDecimal("1500000000.00");
    private static final BigDecimal SLIDING_TX_AMOUNT = new BigDecimal("300000000.00");
    private static final BigDecimal CUMULATIVE_TX_AMOUNT = new BigDecimal("600000000.00");
    private static final BigDecimal MULE_TX_AMOUNT = new BigDecimal("500000000.00");

    public long generateAndStream(long totalTransactions, String batchPrefix, Consumer<TransactionEvent> consumer) {
        if (totalTransactions <= 0) {
            throw new IllegalArgumentException("totalTransactions must be positive, got: " + totalTransactions);
        }
        if (batchPrefix == null || batchPrefix.isBlank() || batchPrefix.length() > MAX_PREFIX_LENGTH) {
            throw new IllegalArgumentException("batchPrefix must be non-blank and <= " + MAX_PREFIX_LENGTH + " chars");
        }
        if (consumer == null) {
            throw new IllegalArgumentException("consumer must not be null");
        }

        LocalDateTime shiftStart = LocalDateTime.of(LocalDate.now(), LocalTime.of(8, 0, 0));
        long seq = 0L;

        // 1. Seeded SINGLE_LIMIT violation (1 event: 1.5B OUT > 1B)
        if (seq < totalTransactions) {
            seq++;
            consumer.accept(new TransactionEvent(
                    txId(batchPrefix, seq), "ACC_TEST_SINGLE", SINGLE_VIOLATION_AMOUNT,
                    shiftStart.plusMinutes(5), CURRENCY_VND, Direction.OUT
            ));
        }

        // 2. Seeded SLIDING_LIMIT violation (4 events: 3x300M within 30s = 900M > 800M + 4th for once-per-shift check)
        int[] slidingOffsets = {600, 615, 630, 640};
        for (int offsetSec : slidingOffsets) {
            if (seq >= totalTransactions) {
                return seq;
            }
            seq++;
            consumer.accept(new TransactionEvent(
                    txId(batchPrefix, seq), "ACC_TEST_SLIDING", SLIDING_TX_AMOUNT,
                    shiftStart.plusSeconds(offsetSec), CURRENCY_VND, Direction.OUT
            ));
        }

        // 3. Seeded CUMULATIVE_LIMIT violation (10 events: 10x600M spaced 2 mins = 6B > 5B, never triggers SLIDING)
        for (int i = 0; i < 10 && seq < totalTransactions; i++) {
            seq++;
            consumer.accept(new TransactionEvent(
                    txId(batchPrefix, seq), "ACC_TEST_CUMULATIVE", CUMULATIVE_TX_AMOUNT,
                    shiftStart.plusMinutes(15 + i * 2L), CURRENCY_VND, Direction.OUT
            ));
        }

        // 4. Seeded MULE_ACCOUNT violation (20 events: 10x500M IN = 5B and 10x500M OUT = 5B spaced 2 mins -> 100% >= 90%)
        for (int i = 0; i < 10 && seq < totalTransactions; i++) {
            seq++;
            LocalDateTime inTime = shiftStart.plusMinutes(2 + i * 2L);
            consumer.accept(new TransactionEvent(
                    txId(batchPrefix, seq), "ACC_TEST_MULE", MULE_TX_AMOUNT,
                    inTime, CURRENCY_VND, Direction.IN
            ));
            if (seq >= totalTransactions) {
                return seq;
            }
            seq++;
            consumer.accept(new TransactionEvent(
                    txId(batchPrefix, seq), "ACC_TEST_MULE", MULE_TX_AMOUNT,
                    inTime.plusSeconds(30), CURRENCY_VND, Direction.OUT
            ));
        }

        // 5. Remaining normal transactions streamed in O(1) RAM
        ThreadLocalRandom random = ThreadLocalRandom.current();
        while (seq < totalTransactions) {
            seq++;
            int accountNum = random.nextInt(1, NORMAL_ACCOUNT_POOL_SIZE + 1);
            long amountVnd = random.nextLong(MIN_NORMAL_AMOUNT, MAX_NORMAL_AMOUNT + 1);
            int offsetSec = random.nextInt(0, SHIFT_DURATION_SECONDS + 1);
            Direction direction = random.nextBoolean() ? Direction.OUT : Direction.IN;

            consumer.accept(new TransactionEvent(
                    txId(batchPrefix, seq),
                    "ACC_" + accountNum,
                    BigDecimal.valueOf(amountVnd),
                    shiftStart.plusSeconds(offsetSec),
                    CURRENCY_VND,
                    direction
            ));
        }

        return seq;
    }

    private String txId(String prefix, long seq) {
        return "TXN-" + prefix + "-" + seq;
    }
}
