package com.example.cashflowproject.rule;

import com.example.cashflowproject.model.AccountSumary;
import com.example.cashflowproject.model.TransactionEvent;
import com.example.cashflowproject.model.ViolationAlert;

import java.util.Optional;

public interface LimitRule {
    Optional<ViolationAlert> validate(TransactionEvent event, AccountSumary sumary);
}
