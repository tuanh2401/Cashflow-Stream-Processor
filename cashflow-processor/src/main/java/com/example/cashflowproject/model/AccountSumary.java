package com.example.cashflowproject.model;

import lombok.Data;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.Deque;

@Data
public class AccountSumary {
    private final String accountId;
    private BigDecimal totalInFlow = BigDecimal.ZERO;
    private BigDecimal totalOutFlow = BigDecimal.ZERO;
    private int transactionCount = 0;
    private LocalDateTime lastUpdated = LocalDateTime.now();
    //Sliding window 60s (out)
    private BigDecimal slidingOutFlow60s = BigDecimal.ZERO;
    private final Deque<SlidingEntry> slidingWindowQueue = new ArrayDeque<>();
    public record SlidingEntry(LocalDateTime timestamp , BigDecimal amount){}
    //Co chong spam canh bao
    private boolean cumulativeAlertTriggered = false; // da canh bao luy ke ca 1h
    private boolean slidingAlertTriggered = false; //da canh bao luy ke 60s
    private boolean muleAlertTriggered = false; // da canh bao tk rua tien chua ?
    public BigDecimal getNetFlow(){
        return totalInFlow.subtract(totalOutFlow);
    }
    //Thuat toan cap nhat gd va truot cua so tgian tren ram
    public synchronized void addTransaction(BigDecimal amount,LocalDateTime timestamp , String direction){
        this.transactionCount++;
        this.lastUpdated = timestamp;
        if("IN".equalsIgnoreCase(direction)){
            this.totalInFlow = this.totalInFlow.add(amount);
        }else if("OUT".equalsIgnoreCase(direction)){
            this.totalOutFlow = this.totalOutFlow.add(amount);
            slidingWindowQueue.addLast(new SlidingEntry(timestamp,amount));
            this.slidingOutFlow60s = this.slidingOutFlow60s.add(amount);
            LocalDateTime cutofftime = timestamp.minusSeconds(60);
            while (!slidingWindowQueue.isEmpty() && slidingWindowQueue.peekFirst().timestamp().isBefore(cutofftime)){
                SlidingEntry expired = slidingWindowQueue.pollFirst();
                this.slidingOutFlow60s = this.slidingOutFlow60s.subtract(expired.amount());
            }
        }
    }
}
