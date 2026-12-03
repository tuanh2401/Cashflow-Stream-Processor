package com.cashflow.v2.messaging;

import com.cashflow.v2.domain.model.TransactionEvent;
import com.cashflow.v2.service.TransactionProcessor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Parallel Kafka batch consumer (4 threads matching 4 partitions).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TransactionKafkaConsumer {

    private final TransactionProcessor transactionProcessor;

    @KafkaListener(
            topics = "${audit.kafka.topic:hvt-transactions}",
            groupId = "${spring.kafka.consumer.group-id:cashflow-hvt-audit-group}",
            concurrency = "${spring.kafka.listener.concurrency:4}"
    )
    public void onBatch(List<TransactionEvent> events) {
        transactionProcessor.processBatch(events);
    }
}
