package com.cashflow.v2.messaging;

import com.cashflow.v2.domain.model.TransactionEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Publishes TransactionEvent records to Kafka partitioned by accountId.
 */
@Component
public class TransactionKafkaProducer {

    private final KafkaTemplate<String, TransactionEvent> kafkaTemplate;
    private final String topic;

    public TransactionKafkaProducer(
            KafkaTemplate<String, TransactionEvent> kafkaTemplate,
            @Value("${audit.kafka.topic:hvt-transactions}") String topic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public void send(TransactionEvent event) {
        kafkaTemplate.send(topic, event.accountId(), event);
    }

    public void flush() {
        kafkaTemplate.flush();
    }
}
