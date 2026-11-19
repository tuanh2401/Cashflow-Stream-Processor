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
public class CumulativeLimitRule extends AbstractLimitRule {
    public CumulativeLimitRule(LimitConfigRepository limitConfigRepository){
        super(limitConfigRepository);
    }
    @Override
    protected String getRuleType(){
        return "CUMULATIVE_LIMIT";
    }
    @AuditAlert(action = "VƯỢT HẠN MỨC LŨY KẾ")
    @Override
    public Optional<ViolationAlert> validate(TransactionEvent event, AccountSumary sumary){
        if(!this.active || sumary.isCumulativeAlertTriggered()){
            return Optional.empty();
        }
        if(sumary.getTotalOutFlow().compareTo(this.threshold) > 0){
            sumary.setCumulativeAlertTriggered(true);
            ViolationAlert alert = new ViolationAlert(
                    event.transactionId(),
                    event.accountId(),
                    getRuleType(),
                    sumary.getTotalOutFlow(),
                    this.threshold,
                    "Tài khoản" + event.accountId() + " vượt hạn mức lũy kế ca 1h: " + sumary.getTotalOutFlow() + " VND",
                    LocalDateTime.now()
            );
            return Optional.of(alert);
        }
        return Optional.empty();
    }
}
