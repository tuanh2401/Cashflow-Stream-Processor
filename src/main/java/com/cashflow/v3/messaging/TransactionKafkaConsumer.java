package com.cashflow.v3.messaging;

import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.processor.TransactionProcessor;
import java.util.ArrayList;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TransactionKafkaConsumer {

    private static final LogAccessor DESER_LOG_ACCESSOR =
            new LogAccessor(LogFactory.getLog(TransactionKafkaConsumer.class));

    private final TransactionProcessor transactionProcessor;

    public TransactionKafkaConsumer(TransactionProcessor transactionProcessor) {
        if (transactionProcessor == null) {
            throw new IllegalArgumentException("transactionProcessor must not be null");
        }
        this.transactionProcessor = transactionProcessor;
    }

    @KafkaListener(
            topics = "${cashflow.kafka.topic.transactions:cashflow-transactions}",
            groupId = "${spring.kafka.consumer.group-id:cashflow-v3-audit-group}"
    )
    public void consumeBatch(List<ConsumerRecord<Object, Object>> records) {
        if (records == null || records.isEmpty()) {
            return;
        }

        List<TransactionEvent> validChunk = new ArrayList<>(records.size());
        for (int i = 0, size = records.size(); i < size; i++) {
            ConsumerRecord<Object, Object> record = records.get(i);
            if (record == null) {
                validChunk.add(null);
                continue;
            }

            DeserializationException deserEx = extractDeserializationException(record);
            if (deserEx != null) {
                if (!validChunk.isEmpty()) {
                    transactionProcessor.processBatch(validChunk);
                }
                log.warn("Routing poison-pill record at topic={}, partition={}, offset={} (batchIndex={}) to DLT",
                        record.topic(), record.partition(), record.offset(), i);
                throw new BatchListenerFailedException("Deserialization failed at batch index " + i, deserEx, record);
            }

            Object value = record.value();
            validChunk.add(value instanceof TransactionEvent event ? event : null);
        }

        if (!validChunk.isEmpty()) {
            transactionProcessor.processBatch(validChunk);
        }
    }

    private DeserializationException extractDeserializationException(ConsumerRecord<Object, Object> record) {
        if (record.value() instanceof DeserializationException valueEx) {
            return valueEx;
        }
        if (record.key() instanceof DeserializationException keyEx) {
            return keyEx;
        }
        // getExceptionFromHeader safely ignores foreign/spoofed headers AND keeps record.headers() intact for DLT
        DeserializationException valueEx = SerializationUtils.getExceptionFromHeader(
                record, KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, DESER_LOG_ACCESSOR
        );
        if (valueEx != null) {
            return valueEx;
        }
        return SerializationUtils.getExceptionFromHeader(
                record, KafkaUtils.KEY_DESERIALIZER_EXCEPTION_HEADER, DESER_LOG_ACCESSOR
        );
    }
}
