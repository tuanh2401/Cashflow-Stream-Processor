package com.cashflow.v2.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Configures the Kafka topic with 4 partitions for ordered per-account parallel consumption.
 */
@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic hvtTransactionsTopic(
            @Value("${audit.kafka.topic:hvt-transactions}") String topicName,
            @Value("${audit.kafka.partitions:4}") int partitions
    ) {
        return TopicBuilder.name(topicName)
                .partitions(partitions)
                .replicas(1)
                .build();
    }
}
