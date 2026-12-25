package com.cashflow.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cashflow.domain.Direction;
import com.cashflow.domain.DomainConstraints;
import com.cashflow.domain.TransactionEvent;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;

class TransactionValidatorTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 30, 0);
    private final TransactionValidator validator = new TransactionValidator("08:00:00", "09:00:00");

    @Test
    void normalizeAndValidate_cleanEvent_returnsSameInstanceZeroAllocation() {
        TransactionEvent event = new TransactionEvent(
                "TXN-1", "ACC-1", new BigDecimal("1000.00"), T0, "VND", Direction.OUT
        );
        TransactionEvent result = validator.normalizeAndValidate(event);
        assertThat(result).isSameAs(event);
    }

    @Test
    void normalizeAndValidate_unicodeWhitespace_stripsFieldsCleanly() {
        TransactionEvent event = new TransactionEvent(
                "\u2003TXN-1 ", " ACC-1\u3000", new BigDecimal("1000.00"), T0, " VND ", Direction.IN
        );
        TransactionEvent result = validator.normalizeAndValidate(event);
        assertThat(result).isNotNull();
        assertThat(result.transactionId()).isEqualTo("TXN-1");
        assertThat(result.accountId()).isEqualTo("ACC-1");
        assertThat(result.currency()).isEqualTo("VND");
    }

    @Test
    void normalizeAndValidate_dirtyOrDosPayloads_returnsNullSafely() {
        assertThat(validator.normalizeAndValidate(null)).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("   ", "ACC-1", new BigDecimal("100"), T0, "VND", Direction.OUT))).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("T".repeat(DomainConstraints.MAX_TRANSACTION_ID_LENGTH + 1),
                        "ACC-1", new BigDecimal("100"), T0, "VND", Direction.OUT))).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "A".repeat(DomainConstraints.MAX_ACCOUNT_ID_LENGTH + 1),
                        new BigDecimal("100"), T0, "VND", Direction.OUT))).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", BigDecimal.ZERO, T0, "VND", Direction.OUT))).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("-1"), T0, "VND", Direction.OUT))).isNull();
        // BigDecimal DoS bombs & DECIMAL(19,2) overflow
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1E+1000000000"), T0, "VND", Direction.OUT))).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1E-10000000"), T0, "VND", Direction.OUT))).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("100000000000000000.00"), T0, "VND", Direction.OUT))).isNull();
        // Out of SQL Server DATETIME2 year [1..9999]
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("100"),
                        LocalDateTime.of(0, 1, 1, 8, 0), "VND", Direction.OUT))).isNull();
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("100"),
                        LocalDateTime.of(10000, 1, 1, 8, 0), "VND", Direction.OUT))).isNull();
        // Unicode-only whitespace currency must be rejected
        assertThat(validator.normalizeAndValidate(
                new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("100"), T0, "\u2003\u3000", Direction.OUT))).isNull();
    }

    @Test
    void normalizeAndValidate_exactDecimal19_2AndSqlYearBoundaries_acceptsMaxAndRejectsOneStepPast() {
        TransactionEvent exactMaxAmount = new TransactionEvent(
                "TXN-MAX", "ACC-1", DomainConstraints.MAX_DECIMAL_19_2,
                LocalDateTime.of(DomainConstraints.MIN_SQL_YEAR, 1, 1, 8, 0, 0), "VND", Direction.OUT
        );
        TransactionEvent exactMaxYear = new TransactionEvent(
                "TXN-Y9999", "ACC-1", new BigDecimal("0.01"),
                LocalDateTime.of(DomainConstraints.MAX_SQL_YEAR, 12, 31, 8, 59, 59), "VND", Direction.OUT
        );
        TransactionEvent overMaxAmount = new TransactionEvent(
                "TXN-OVER", "ACC-1", new BigDecimal("99999999999999999.991"), T0, "VND", Direction.OUT
        );

        assertThat(validator.normalizeAndValidate(exactMaxAmount)).isSameAs(exactMaxAmount);
        assertThat(validator.normalizeAndValidate(exactMaxYear)).isSameAs(exactMaxYear);
        assertThat(validator.normalizeAndValidate(overMaxAmount)).isNull();
    }

    @Test
    void isWithinWindow_checksInclusiveBoundariesAccurately() {
        assertThat(validator.isWithinWindow(LocalDateTime.of(2026, 12, 15, 7, 59, 59))).isFalse();
        assertThat(validator.isWithinWindow(LocalDateTime.of(2026, 12, 15, 8, 0, 0))).isTrue();
        assertThat(validator.isWithinWindow(LocalDateTime.of(2026, 12, 15, 9, 0, 0))).isTrue();
        assertThat(validator.isWithinWindow(LocalDateTime.of(2026, 12, 15, 9, 0, 0, 1))).isFalse();
        assertThat(validator.isWithinWindow(null)).isFalse();
    }

    @Test
    void constructor_invalidTimeWindow_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new TransactionValidator(null, "09:00:00"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TransactionValidator("08:00:00", "bad-time"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TransactionValidator("09:00:00", "08:00:00"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
