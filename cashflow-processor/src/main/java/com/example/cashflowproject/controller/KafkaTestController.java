package com.example.cashflowproject.controller;

import com.example.baseservice.annotation.LogExecution;
import com.example.cashflowproject.ingestion.TransactionSource;
import com.example.cashflowproject.kafka.KafkaTransactionConsumer;
import com.example.cashflowproject.kafka.KafkaTransactionProducer;
import com.example.cashflowproject.model.TransactionEvent;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequiredArgsConstructor
@Tag(name = "Kafka Stream Testing")
public class KafkaTestController {

    private final TransactionSource transactionSource;
    private final KafkaTransactionProducer producer;
    private final KafkaTransactionConsumer consumer;

    @LogExecution(action = "ĐẨY DỮ LIỆU LÊN KAFKA")
    @GetMapping("/api/kafka/publish")
    public String publishTransactions(@RequestParam(defaultValue = "1000000") int count) {
        log.info("[Kafka Producer] Chuẩn bị đẩy {} giao dịch lên Kafka...", count);
        consumer.prepareNewBatch(count);

        long startTime = System.currentTimeMillis();
        Iterable<TransactionEvent> transactions = transactionSource.getTransactions(count);
        for (TransactionEvent tx : transactions) {
            producer.sendTransaction(tx);
        }
        long duration = System.currentTimeMillis() - startTime;
        log.info("[Kafka Producer] Đã đẩy xong {} giao dịch vào Kafka mất {} ms!", count, duration);
        return "Đã đẩy thành công " + count + " giao dịch lên Kafka trong " + duration + " ms! 4 luồng Consumer đang xử lý song song trên 4 Partitions...";
    }
}
