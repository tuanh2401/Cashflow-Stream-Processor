package com.example.baseservice.aspect;

import com.example.baseservice.annotation.CheckIdempotent;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Aspect
@Component
public class IdempotencyAspect {
    private final Set<String> processedTransactions = ConcurrentHashMap.newKeySet();
    @Around("@annotation(checkIdempotent)")
    public Object handleIdempotency(ProceedingJoinPoint joinPoint, CheckIdempotent checkIdempotent) throws Throwable{
        Object[] args = joinPoint.getArgs();
        String txnId = null;
        for(Object arg : args){
            if(arg != null && arg.toString().contains("transactionId")){
                txnId = arg.toString();
            }
        }
        if (txnId != null && !processedTransactions.add(txnId)){
            log.warn("Phát hiện giao dịch trùng lặp: {} , bỏ qua",txnId);
            return null;
        }
        return joinPoint.proceed();
    }
}
