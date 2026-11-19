package com.example.baseservice.aspect;

import com.example.baseservice.annotation.LogExecution;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.stereotype.Component;

import java.util.Arrays;

@Slf4j
@Aspect
@Component
public class LogExecutionAspect {
    @Around("@annotation(logExecution)")
    public Object handleLogging(ProceedingJoinPoint joinPoint, LogExecution logExecution) throws  Throwable{
        String methodName = joinPoint.getSignature().toShortString();
        String actionName = logExecution.action().isEmpty() ? methodName : logExecution.action();
        Object[] args = joinPoint.getArgs();
        log.info("Action : {} - Method : {} - Input : {}",actionName,methodName, Arrays.toString(args));
        long startTime = System.currentTimeMillis();
        Object result;
        try{
            result = joinPoint.proceed();
        }catch (Throwable ex){
            long duration = System.currentTimeMillis() - startTime;
            log.error("Action : {} - Method : {} - Failed : {} | Time : {} ms ",actionName,methodName,ex.getCause(),duration);
            throw ex;
        }
        long duration = System.currentTimeMillis() - startTime;
        log.info("Action : {} - Method : {} - Output : {} | Thời gian : {} ms",actionName,methodName,result,duration);
        return result;
    }
}
