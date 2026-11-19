package com.example.cashflowproject.rule;

import com.example.baseservice.annotation.AuditAlert;
import com.example.cashflowproject.model.AccountSumary;
import com.example.cashflowproject.model.TransactionEvent;
import com.example.cashflowproject.model.ViolationAlert;
import com.example.cashflowproject.repository.LimitConfigRepository;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

@Component
public class MuleAccountRule extends AbstractLimitRule {
    public MuleAccountRule(LimitConfigRepository limitConfigRepository){
        super(limitConfigRepository);
    }
    @Override
    protected  String getRuleType(){
        return "MULE_ACCOUNT";
    }
    @AuditAlert(action = "TÀI KHOẢN TRUNG CHUYỂN RỬA TIỀN")
    @Override
    public Optional<ViolationAlert> validate(TransactionEvent event , AccountSumary sumary){
        if(!this.active || sumary.isMuleAlertTriggered()){
            return Optional.empty();
        }
        //Đk1: Tổng tiền vào >= ngưỡng cấu hình
        boolean hasLargeInFlow = sumary.getTotalInFlow().compareTo(this.threshold) >= 0;
        //Đk2: tổng tiền ra >= ngưỡng cấu hình
        boolean hasLargeOutFlow = sumary.getTotalOutFlow().compareTo(this.threshold) >= 0;
        //Đk3 : Tỷ lệ rút sạch >= 90% số tiền đã nhận (vào bao nhiêu ra bấy nhiêu)
        boolean isFlushedClean = sumary.getTotalOutFlow().compareTo(
                sumary.getTotalInFlow().multiply(new BigDecimal("0.90"))
        ) >= 0;
        if(hasLargeInFlow && hasLargeOutFlow && isFlushedClean){
            sumary.setMuleAlertTriggered(true);
            ViolationAlert alert = new ViolationAlert(
                    event.transactionId(),
                    event.accountId(),
                    getRuleType(),
                    sumary.getTotalOutFlow(),
                    this.threshold,
                    "Phát hiện tài khoản trung chuyển rửa tiền " + event.accountId() + ": Tiền vào " + sumary.getTotalInFlow() + " VND, tiền ra " + sumary.getTotalOutFlow() + " VND",
                    LocalDateTime.now()
            );
            return Optional.of(alert);
        }
        return Optional.empty();
    }
}
