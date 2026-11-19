package com.example.baseservice.aspect;

import com.example.baseservice.annotation.AuditAlert;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.JoinPoint;
import org.aspectj.lang.annotation.AfterReturning;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Slf4j
@Aspect
@Component
public class AuditAlertAspect {
    @AfterReturning(pointcut = "@annotation(auditAlert)",returning = "result")
    public void auditViolation(JoinPoint joinPoint, AuditAlert auditAlert, Object result){
        if(result instanceof Optional<?> optional && optional.isPresent()){
            Object alertData = optional.get();
            log.warn("Phát hiện vi phạm {} : {}",auditAlert.action(),alertData);
        }
    }
}
