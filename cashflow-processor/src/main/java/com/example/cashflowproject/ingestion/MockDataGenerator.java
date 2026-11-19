package com.example.cashflowproject.ingestion;

import com.example.cashflowproject.model.TransactionEvent;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.Random;

@Component
public class MockDataGenerator implements TransactionSource {

    @Override
    public Iterable<TransactionEvent> getTransactions(int totalCount) {
        return () -> new Iterator<>() {
            private int current = 0;
            private final Random random = new Random();
            private final LocalDateTime startTime = LocalDate.now().atTime(8,0,0);

            @Override
            public boolean hasNext() {
                return current < totalCount;
            }

            @Override
            public TransactionEvent next() {
                current++;
                String txnId = "TXN_" + String.format("%07d", current);
                LocalDateTime txnTime = startTime.plusSeconds(random.nextInt(3600)); // Rải đều từ 8h - 9h
                //L1
                if (current == 200_000) {
                    return new TransactionEvent(txnId, "ACC_FRAUD_L1_01", new BigDecimal("1200000000"), txnTime, "VND", "OUT");
                }
                if (current == 700_000) {
                    return new TransactionEvent(txnId, "ACC_FRAUD_L1_02", new BigDecimal("2500000000"), txnTime, "VND", "OUT");
                }
                //Sliding 60s
                if (current == 150_001) {
                    LocalDateTime t1 = startTime.plusMinutes(15).plusSeconds(10);
                    return new TransactionEvent(txnId, "ACC_FRAUD_SLIDING", new BigDecimal("500000000"), t1, "VND", "OUT");
                }
                if (current == 150_002) {
                    LocalDateTime t2 = startTime.plusMinutes(15).plusSeconds(40); // Cách lệnh trước 30s
                    return new TransactionEvent(txnId, "ACC_FRAUD_SLIDING", new BigDecimal("500000000"), t2, "VND", "OUT");
                }
                //1h
                if (current >= 350_001 && current <= 350_007) {
                    return new TransactionEvent(txnId, "ACC_FRAUD_CUMULATIVE", new BigDecimal("800000000"), txnTime, "VND", "OUT");
                }
                //Mule Account
                if (current >= 500_001 && current <= 500_006) {
                    return new TransactionEvent(txnId, "ACC_FRAUD_MULE", new BigDecimal("1000000000"), txnTime, "VND", "IN");
                }
                if (current >= 500_007 && current <= 500_013) {
                    return new TransactionEvent(txnId, "ACC_FRAUD_MULE", new BigDecimal("800000000"), txnTime, "VND", "OUT");
                }

                //Bthg
                String accountId = "ACC_" + String.format("%04d", random.nextInt(10_000));
                BigDecimal amount = BigDecimal.valueOf(10_000 + random.nextInt(4_990_000));
                // Ngẫu nhiên 50% tiền vào (IN), 50% tiền ra (OUT)
                String direction = random.nextBoolean() ? "IN" : "OUT";

                return new TransactionEvent(txnId, accountId, amount, txnTime, "VND", direction);
            }
        };
    }
}