package com.example.cashflowproject.ingestion;

import com.example.cashflowproject.model.TransactionEvent;

public interface TransactionSource {
    Iterable<TransactionEvent> getTransactions(int totalCount);
}
