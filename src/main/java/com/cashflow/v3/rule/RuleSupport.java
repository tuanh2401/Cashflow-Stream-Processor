package com.cashflow.v3.rule;

import com.cashflow.v3.domain.LimitConfig;
import com.cashflow.v3.domain.TransactionEvent;
import java.math.BigDecimal;
import java.math.RoundingMode;

final class RuleSupport {

    static final String DEFAULT_ALERT_STATUS = "OPEN";
    static final int MAX_DESCRIPTION_LENGTH = 500;
    static final int MAX_BATCH_NAME_LENGTH = 100;
    static final BigDecimal MAX_DECIMAL_19_2 = new BigDecimal("99999999999999999.99");
    private static final int MAX_PLAIN_FORMAT_SCALE = 18;
    private static final int MAX_PLAIN_FORMAT_INT_DIGITS = 30;

    private RuleSupport() {
    }

    static boolean hasRequiredEventMetadata(TransactionEvent event) {
        return event != null
                && event.transactionId() != null && !event.transactionId().isBlank()
                && event.accountId() != null && !event.accountId().isBlank()
                && event.timestamp() != null
                && event.direction() != null;
    }

    static boolean isActiveConfig(LimitConfig config) {
        return config != null
                && config.isEnabled()
                && config.getThresholdAmount() != null
                && config.getThresholdAmount().compareTo(BigDecimal.ZERO) > 0;
    }

    static String truncateDescription(String description) {
        if (description == null || description.length() <= MAX_DESCRIPTION_LENGTH) {
            return description;
        }
        return description.substring(0, MAX_DESCRIPTION_LENGTH);
    }

    /**
     * Prevents OutOfMemoryError when formatting extreme BigDecimal exponents (e.g., 1E+1000000000)
     * by falling back to compact scientific notation before ever calling toPlainString().
     */
    static String safeFormatAmount(BigDecimal value) {
        if (value == null) {
            return "null";
        }
        int scale = value.scale();
        long integerDigits = (long) value.precision() - scale;
        if (Math.abs((long) scale) > MAX_PLAIN_FORMAT_SCALE || integerDigits > MAX_PLAIN_FORMAT_INT_DIGITS) {
            return value.toString();
        }
        return value.toPlainString();
    }

    /**
     * Clamps violatedAmount to SQL Server DECIMAL(19, 2) ceiling without allocating giant unscaled values.
     */
    static BigDecimal clampDecimal19_2(BigDecimal value) {
        if (value == null) {
            return null;
        }
        long integerDigits = (long) value.precision() - value.scale();
        if (value.signum() > 0 && integerDigits > 17L) {
            return MAX_DECIMAL_19_2;
        }
        if (value.compareTo(MAX_DECIMAL_19_2) > 0) {
            return MAX_DECIMAL_19_2;
        }
        if (integerDigits < -2L) {
            return BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
        }
        if (value.scale() > 2) {
            return value.setScale(2, RoundingMode.HALF_UP);
        }
        return value;
    }
}
