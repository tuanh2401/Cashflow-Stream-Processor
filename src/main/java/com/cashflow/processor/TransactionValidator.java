package com.cashflow.processor;

import com.cashflow.domain.DomainConstraints;
import com.cashflow.domain.TransactionEvent;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeParseException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TransactionValidator {

    private final LocalTime windowStart;
    private final LocalTime windowEnd;

    public TransactionValidator(
            @Value("${cashflow.audit.window-start}") String windowStart,
            @Value("${cashflow.audit.window-end}") String windowEnd
    ) {
        if (windowStart == null || windowStart.isBlank() || windowEnd == null || windowEnd.isBlank()) {
            throw new IllegalArgumentException("windowStart and windowEnd must not be null or blank");
        }
        LocalTime parsedStart;
        LocalTime parsedEnd;
        try {
            parsedStart = LocalTime.parse(windowStart);
            parsedEnd = LocalTime.parse(windowEnd);
        } catch (DateTimeParseException ex) {
            throw new IllegalArgumentException("Invalid time window format", ex);
        }
        if (parsedStart.isAfter(parsedEnd)) {
            throw new IllegalArgumentException("windowStart must not be after windowEnd");
        }
        this.windowStart = parsedStart;
        this.windowEnd = parsedEnd;
    }

    public TransactionEvent normalizeAndValidate(TransactionEvent event) {
        if (event == null
                || event.transactionId() == null
                || event.accountId() == null
                || event.amount() == null
                || event.timestamp() == null
                || event.direction() == null
                || event.currency() == null) {
            return null;
        }
        // Use strip() (Unicode-aware) so isEmpty() matches String.isBlank() across all downstream stores
        String txId = event.transactionId().strip();
        String accId = event.accountId().strip();
        String currency = event.currency().strip();
        if (txId.isEmpty() || txId.length() > DomainConstraints.MAX_TRANSACTION_ID_LENGTH
                || accId.isEmpty() || accId.length() > DomainConstraints.MAX_ACCOUNT_ID_LENGTH
                || currency.isEmpty()) {
            return null;
        }

        // O(1) exponent/scale guard prevents BigDecimal DoS bombs (e.g., 1E+1000000000 or 1E-10000000)
        BigDecimal amount = event.amount();
        long integerDigits = (long) amount.precision() - amount.scale();
        if (Math.abs((long) amount.scale()) > DomainConstraints.MAX_DECIMAL_SCALE
                || integerDigits > DomainConstraints.MAX_DECIMAL_19_2_INTEGER_DIGITS
                || amount.compareTo(BigDecimal.ZERO) <= 0
                || amount.compareTo(DomainConstraints.MAX_DECIMAL_19_2) > 0) {
            return null;
        }

        int year = event.timestamp().getYear();
        if (year < DomainConstraints.MIN_SQL_YEAR || year > DomainConstraints.MAX_SQL_YEAR) {
            return null;
        }

        // Zero allocation on the hot path when strings are already trimmed
        if (txId.equals(event.transactionId())
                && accId.equals(event.accountId())
                && currency.equals(event.currency())) {
            return event;
        }
        return new TransactionEvent(txId, accId, amount, event.timestamp(), currency, event.direction());
    }

    public boolean isWithinWindow(LocalDateTime timestamp) {
        if (timestamp == null) {
            return false;
        }
        LocalTime txTime = timestamp.toLocalTime();
        return !txTime.isBefore(windowStart) && !txTime.isAfter(windowEnd);
    }

    public LocalTime getWindowStart() {
        return windowStart;
    }

    public LocalTime getWindowEnd() {
        return windowEnd;
    }
}
