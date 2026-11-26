package com.example.cashflowproject.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AccountSumaryTest {

    @Test
    void testInAndOutFlowAndNetFlow() {
        AccountSumary summary = new AccountSumary("ACC_01");
        LocalDateTime now = LocalDateTime.of(2026, 11, 26, 8, 0, 0);

        summary.addTransaction(new BigDecimal("10000000"), now, "IN");
        summary.addTransaction(new BigDecimal("3000000"), now.plusSeconds(10), "OUT");

        assertEquals(new BigDecimal("10000000"), summary.getTotalInFlow());
        assertEquals(new BigDecimal("3000000"), summary.getTotalOutFlow());
        assertEquals(new BigDecimal("7000000"), summary.getNetFlow());
        assertEquals(2, summary.getTransactionCount());
    }

    @Test
    void testSlidingWindow60s_ShouldTrimExpiredTransactions() {
        AccountSumary summary = new AccountSumary("ACC_SLIDING");
        LocalDateTime t0 = LocalDateTime.of(2026, 11, 26, 8, 0, 0);

        // 08:00:00 -> Rút 500tr (trong cửa sổ 60s)
        summary.addTransaction(new BigDecimal("500000000"), t0, "OUT");
        assertEquals(new BigDecimal("500000000"), summary.getSlidingOutFlow60s());

        // 08:00:30 (cách 30s) -> Rút thêm 500tr => Tổng 60s = 1 tỷ
        summary.addTransaction(new BigDecimal("500000000"), t0.plusSeconds(30), "OUT");
        assertEquals(new BigDecimal("1000000000"), summary.getSlidingOutFlow60s());

        // 08:01:10 (cách giao dịch đầu 70s > 60s, cách giao dịch hai 40s <= 60s)
        // Giao dịch đầu tiên (500tr) phải bị tỉa bỏ khỏi slidingOutFlow60s!
        summary.addTransaction(new BigDecimal("200000000"), t0.plusSeconds(70), "OUT");

        // Cửa sổ 60s chỉ còn: 500tr (08:00:30) + 200tr (08:01:10) = 700tr
        assertEquals(new BigDecimal("700000000"), summary.getSlidingOutFlow60s());
        // Nhưng tổng lũy kế cả ca (totalOutFlow) vẫn phải là 1.2 tỷ
        assertEquals(new BigDecimal("1200000000"), summary.getTotalOutFlow());
    }
}