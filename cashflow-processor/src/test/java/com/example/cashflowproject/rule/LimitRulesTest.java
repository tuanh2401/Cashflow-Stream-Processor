package com.example.cashflowproject.rule;

import com.example.cashflowproject.entity.LimitConfig;
import com.example.cashflowproject.model.AccountSumary;
import com.example.cashflowproject.model.TransactionEvent;
import com.example.cashflowproject.model.ViolationAlert;
import com.example.cashflowproject.repository.LimitConfigRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LimitRulesTest {

    @Mock
    private LimitConfigRepository limitConfigRepository;

    private LimitConfig mockConfig(String ruleType, String amount) {
        return LimitConfig.builder()
                .ruleType(ruleType)
                .thresholdAmount(new BigDecimal(amount))
                .status("ACTIVE")
                .build();
    }

    @Test
    void testSingleLimitRule() {
        when(limitConfigRepository.findByRuleType("SINGLE_LIMIT"))
                .thenReturn(Optional.of(mockConfig("SINGLE_LIMIT", "1000000000")));

        SingleLimitRule rule = new SingleLimitRule(limitConfigRepository);
        rule.init();

        LocalDateTime now = LocalDateTime.now();
        AccountSumary summary = new AccountSumary("ACC_01");

        // 1. Giao dịch OUT 1.2 tỷ (> 1 tỷ) -> Phải bắt vi phạm
        TransactionEvent txOutOver = new TransactionEvent("TXN_1", "ACC_01", new BigDecimal("1200000000"), now, "VND", "OUT");
        Optional<ViolationAlert> alert1 = rule.validate(txOutOver, summary);
        assertTrue(alert1.isPresent());
        assertEquals("SINGLE_LIMIT", alert1.get().ruleType());
        assertEquals("ACC_01", alert1.get().accountId());
        System.out.println(">>> [SINGLE_LIMIT] ALERT BẮT ĐƯỢC: " + alert1.get().message());

        // 2. Giao dịch IN 2 tỷ (> 1 tỷ nhưng là tiền VÀO) -> Hợp lệ
        TransactionEvent txInOver = new TransactionEvent("TXN_2", "ACC_01", new BigDecimal("2000000000"), now, "VND", "IN");
        assertTrue(rule.validate(txInOver, summary).isEmpty());

        // 3. Giao dịch OUT 500tr (<= 1 tỷ) -> Hợp lệ
        TransactionEvent txOutNormal = new TransactionEvent("TXN_3", "ACC_01", new BigDecimal("500000000"), now, "VND", "OUT");
        assertTrue(rule.validate(txOutNormal, summary).isEmpty());
    }

    @Test
    void testSlidingLimitRule_AndAntiSpam() {
        when(limitConfigRepository.findByRuleType("SLIDING_LIMIT"))
                .thenReturn(Optional.of(mockConfig("SLIDING_LIMIT", "800000000")));

        SlidingLimitRule rule = new SlidingLimitRule(limitConfigRepository);
        rule.init();

        LocalDateTime t0 = LocalDateTime.of(2026, 11, 26, 8, 15, 0);
        AccountSumary summary = new AccountSumary("ACC_SLIDING");

        // Lần 1: Rút 500tr -> Chưa vượt 800tr
        summary.addTransaction(new BigDecimal("500000000"), t0, "OUT");
        TransactionEvent tx1 = new TransactionEvent("TXN_1", "ACC_SLIDING", new BigDecimal("500000000"), t0, "VND", "OUT");
        assertTrue(rule.validate(tx1, summary).isEmpty());

        // Lần 2 (sau 30s): Rút thêm 500tr (tổng 1 tỷ > 800tr) -> Vi phạm!
        summary.addTransaction(new BigDecimal("500000000"), t0.plusSeconds(30), "OUT");
        TransactionEvent tx2 = new TransactionEvent("TXN_2", "ACC_SLIDING", new BigDecimal("500000000"), t0.plusSeconds(30), "VND", "OUT");
        Optional<ViolationAlert> alert = rule.validate(tx2, summary);
        assertTrue(alert.isPresent());
        assertEquals("SLIDING_LIMIT", alert.get().ruleType());
        assertEquals("ACC_SLIDING", alert.get().accountId());
        assertTrue(summary.isSlidingAlertTriggered());
        System.out.println(">>> [SLIDING_LIMIT] ALERT BẮT ĐƯỢC: " + alert.get().message());

        // Lần 3: Rút thêm 100tr nữa -> Đã bật cờ chống spam nên không bắn alert lặp lại
        summary.addTransaction(new BigDecimal("100000000"), t0.plusSeconds(40), "OUT");
        TransactionEvent tx3 = new TransactionEvent("TXN_3", "ACC_SLIDING", new BigDecimal("100000000"), t0.plusSeconds(40), "VND", "OUT");
        assertTrue(rule.validate(tx3, summary).isEmpty());
    }

    @Test
    void testCumulativeLimitRule_AndAntiSpam() {
        when(limitConfigRepository.findByRuleType("CUMULATIVE_LIMIT"))
                .thenReturn(Optional.of(mockConfig("CUMULATIVE_LIMIT", "5000000000")));

        CumulativeLimitRule rule = new CumulativeLimitRule(limitConfigRepository);
        rule.init();

        LocalDateTime now = LocalDateTime.now();
        AccountSumary summary = new AccountSumary("ACC_CUMU");

        // Rút 5 tỷ (chưa vượt ngưỡng > 5 tỷ)
        summary.addTransaction(new BigDecimal("5000000000"), now, "OUT");
        TransactionEvent tx1 = new TransactionEvent("TXN_1", "ACC_CUMU", new BigDecimal("5000000000"), now, "VND", "OUT");
        assertTrue(rule.validate(tx1, summary).isEmpty());

        // Rút thêm 600tr -> Tổng 5.6 tỷ > 5 tỷ -> Vi phạm!
        summary.addTransaction(new BigDecimal("600000000"), now.plusMinutes(5), "OUT");
        TransactionEvent tx2 = new TransactionEvent("TXN_2", "ACC_CUMU", new BigDecimal("600000000"), now.plusMinutes(5), "VND", "OUT");
        Optional<ViolationAlert> alert = rule.validate(tx2, summary);
        assertTrue(alert.isPresent());
        assertEquals("CUMULATIVE_LIMIT", alert.get().ruleType());
        assertEquals("ACC_CUMU", alert.get().accountId());
        assertTrue(summary.isCumulativeAlertTriggered());
        System.out.println(">>> [CUMULATIVE_LIMIT] ALERT BẮT ĐƯỢC: " + alert.get().message());

        // Rút thêm lần nữa -> Không spam cảnh báo
        summary.addTransaction(new BigDecimal("100000000"), now.plusMinutes(10), "OUT");
        TransactionEvent tx3 = new TransactionEvent("TXN_3", "ACC_CUMU", new BigDecimal("100000000"), now.plusMinutes(10), "VND", "OUT");
        assertTrue(rule.validate(tx3, summary).isEmpty());
    }

    @Test
    void testMuleAccountRule() {
        when(limitConfigRepository.findByRuleType("MULE_ACCOUNT"))
                .thenReturn(Optional.of(mockConfig("MULE_ACCOUNT", "5000000000")));

        MuleAccountRule rule = new MuleAccountRule(limitConfigRepository);
        rule.init();

        LocalDateTime now = LocalDateTime.now();
        AccountSumary summary = new AccountSumary("ACC_MULE");

        // Nhận 6 tỷ IN
        summary.addTransaction(new BigDecimal("6000000000"), now, "IN");
        // Rút 5 tỷ OUT (tỷ lệ 5/6 = 83.3% < 90%) -> Chưa bị bắt Mule
        summary.addTransaction(new BigDecimal("5000000000"), now.plusMinutes(1), "OUT");
        TransactionEvent tx1 = new TransactionEvent("TXN_1", "ACC_MULE", new BigDecimal("5000000000"), now.plusMinutes(1), "VND", "OUT");
        assertTrue(rule.validate(tx1, summary).isEmpty());

        // Rút thêm 600tr (tổng OUT = 5.6 tỷ ~ 93.3% >= 90%) -> Bắt trọn Mule Account!
        summary.addTransaction(new BigDecimal("600000000"), now.plusMinutes(2), "OUT");
        TransactionEvent tx2 = new TransactionEvent("TXN_2", "ACC_MULE", new BigDecimal("600000000"), now.plusMinutes(2), "VND", "OUT");
        Optional<ViolationAlert> alert = rule.validate(tx2, summary);
        assertTrue(alert.isPresent());
        assertEquals("MULE_ACCOUNT", alert.get().ruleType());
        assertEquals("ACC_MULE", alert.get().accountId());
        System.out.println(">>> [MULE_ACCOUNT] ALERT BẮT ĐƯỢC: " + alert.get().message());
    }
}