package com.example.cashflowproject.kafka;

import com.example.cashflowproject.model.TransactionEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaTransactionProducer {
    public static final String TOPIC_NAME = "cashflow-transactions";
    private final KafkaTemplate<String,Object> kafkaTemplate;
    public  void sendTransaction(TransactionEvent event){
        kafkaTemplate.send(TOPIC_NAME,event.accountId(),event);
    }
}
