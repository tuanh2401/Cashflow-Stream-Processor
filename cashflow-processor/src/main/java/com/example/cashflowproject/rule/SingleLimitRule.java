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
public class SingleLimitRule extends AbstractLimitRule {
    public SingleLimitRule(LimitConfigRepository limitConfigRepository){
        super(limitConfigRepository);
    }
    @Override
    protected String getRuleType(){
        return "SINGLE_LIMIT";
    }
    @AuditAlert(action = "VƯỢT HẠN MỨC ĐƠN")
    @Override
    public Optional<ViolationAlert> validate(TransactionEvent event , AccountSumary sumary){
        if(!this.active){
            return Optional.empty();
        }
        //Ktra tien ra
        if(!"OUT".equalsIgnoreCase(event.direction())){
            return Optional.empty();
        }
        if(event.amount().compareTo(this.threshold) > 0){
            ViolationAlert alert = new ViolationAlert(
                    event.transactionId(),
                    event.accountId(),
                    getRuleType(),
                    event.amount(),
                    this.threshold,
                    "Giao dịch " + event.transactionId() + " vượt hạn mức đơn: " + event.amount() + " VND",
                    LocalDateTime.now()
            );
            return Optional.of(alert);
        }
        return Optional.empty();
    }
}
