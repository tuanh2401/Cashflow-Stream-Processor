package com.example.cashflowproject.processor;

import com.example.baseservice.annotation.CheckIdempotent;
import com.example.baseservice.annotation.TrackTime;
import com.example.cashflowproject.entity.AlertEvent;
import com.example.cashflowproject.model.AccountSumary;
import com.example.cashflowproject.model.TransactionEvent;
import com.example.cashflowproject.model.ViolationAlert;
import com.example.cashflowproject.repository.AlertEventRepository;
import com.example.cashflowproject.rule.LimitRule;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Service
@RequiredArgsConstructor
public class CashFlowProcessor {
    private final List<LimitRule> rules;
    private final AlertEventRepository alertEventRepository;
    private final Map<String, AccountSumary> accountStateMap = new ConcurrentHashMap<>();
    private final AtomicInteger violationCount = new AtomicInteger(0);
    private final Map<String,AtomicInteger> violationStats = new ConcurrentHashMap<>();
    @CheckIdempotent
    public void processTransaction(TransactionEvent event){
        AccountSumary sumary = accountStateMap.computeIfAbsent(
                event.accountId(),
                accId -> new AccountSumary(accId)
        );
        sumary.addTransaction(event.amount(),event.timeStamp(), event.direction());
        for(LimitRule rule : rules){
            Optional<ViolationAlert> alertOpt = rule.validate(event,sumary);
            if(alertOpt.isPresent()){
                ViolationAlert alert = alertOpt.get();
                violationCount.incrementAndGet();
                violationStats.computeIfAbsent(alert.ruleType(), k -> new AtomicInteger(0)).incrementAndGet();
                AlertEvent entity = AlertEvent.builder()
                        .transactionId(alert.transactionId())
                        .accountId(alert.accountId())
                        .ruleType(alert.ruleType())
                        .amount(alert.amount())
                        .limitThreshold(alert.limitThreshold())
                        .message(alert.message())
                        .status("NEW")
                        .build();
                alertEventRepository.save(entity);
            }
        }
    }
    public int getViolationCount(){
        return violationCount.get();
    }
    public int getAccountCount(){
        return accountStateMap.size();
    }
    public int getViolationCountByRule(String ruleType){
        return violationStats.getOrDefault(ruleType, new AtomicInteger(0)).get();
    }
}
