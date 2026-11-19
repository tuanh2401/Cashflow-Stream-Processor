package com.example.baseservice.aspect;

import com.example.baseservice.annotation.TrackTime;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.stereotype.Component;

@Slf4j
@Aspect
@Component
public class TrackTimeAspect {
    @Around("@annotation(trackTime)")
    public Object measureExecutionTime(ProceedingJoinPoint joinPoint, TrackTime trackTime) throws Throwable{
        long startTime = System.currentTimeMillis();
        Object result = joinPoint.proceed();
        long executionTime = System.currentTimeMillis() - startTime;
        log.info("Performance : {} - Thời gian hoàn thành : {} ms ({} giây)",trackTime.taskName(),executionTime,(double) executionTime/1000);
        return result;
    }
}
