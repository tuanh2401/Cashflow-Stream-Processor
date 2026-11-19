package com.example.cashflowproject.rule;

import com.example.baseservice.annotation.AuditAlert;
import com.example.cashflowproject.model.AccountSumary;
import com.example.cashflowproject.model.TransactionEvent;
import com.example.cashflowproject.model.ViolationAlert;
import com.example.cashflowproject.repository.LimitConfigRepository;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Optional;

@Component
public class SlidingLimitRule extends AbstractLimitRule {
    public SlidingLimitRule(LimitConfigRepository limitConfigRepository){
        super(limitConfigRepository);
    }
    @Override
    protected String getRuleType(){
        return "SLIDING_LIMIT";
    }
    @AuditAlert(action = "VƯỢT HẠN MỨC TRƯỢT 60S")
    @Override
    public Optional<ViolationAlert> validate(TransactionEvent event, AccountSumary sumary){
        if(!this.active || sumary.isSlidingAlertTriggered()){
            return Optional.empty();
        }
        //Ktra tien rut trong 60s gan nhat
        if(sumary.getSlidingOutFlow60s().compareTo(this.threshold) > 0){
            sumary.setSlidingAlertTriggered(true);
            ViolationAlert alert = new ViolationAlert(
                    event.transactionId(),
                    event.accountId(),
                    getRuleType(),
                    sumary.getSlidingOutFlow60s(),
                    this.threshold,
                    "Tài khoản " + event.accountId() + " rút tiền dồn dập trong 60 giây: " + sumary.getSlidingOutFlow60s() + " VND (vượt ngưỡng " + this.threshold + " VND)",
                    LocalDateTime.now()
            );
            return Optional.of(alert);
        }
        return Optional.empty();
    }
}
