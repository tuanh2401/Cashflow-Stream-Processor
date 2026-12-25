package com.cashflow.domain;

import java.math.BigDecimal;

public final class DomainConstraints {

    public static final int MAX_BATCH_NAME_LENGTH = 100;
    public static final int MAX_TRANSACTION_ID_LENGTH = 100;
    public static final int MAX_ACCOUNT_ID_LENGTH = 100;
    public static final int MAX_DESCRIPTION_LENGTH = 500;
    public static final int MAX_STATUS_LENGTH = 30;
    public static final int MAX_DECIMAL_SCALE = 18;
    public static final long MAX_DECIMAL_19_2_INTEGER_DIGITS = 17L;
    public static final BigDecimal MAX_DECIMAL_19_2 = new BigDecimal("99999999999999999.99");
    public static final int MIN_SQL_YEAR = 1;
    public static final int MAX_SQL_YEAR = 9999;

    private DomainConstraints() {
    }
}
