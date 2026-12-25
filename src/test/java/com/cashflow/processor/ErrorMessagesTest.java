package com.cashflow.processor;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ErrorMessagesTest {

    @Test
    void format_nonBlankMessage_returnsMessage() {
        assertThat(ErrorMessages.format(new IllegalStateException("DB connection refused")))
                .isEqualTo("DB connection refused");
    }

    @Test
    void format_nullOrBlankMessage_fallsBackToSimpleClassName() {
        assertThat(ErrorMessages.format(new NullPointerException()))
                .isEqualTo("NullPointerException");
        assertThat(ErrorMessages.format(new IllegalArgumentException("   ")))
                .isEqualTo("IllegalArgumentException");
    }

    @Test
    void format_nullThrowable_returnsUnknownErrorSafely() {
        assertThat(ErrorMessages.format(null)).isEqualTo("Unknown error");
    }
}
