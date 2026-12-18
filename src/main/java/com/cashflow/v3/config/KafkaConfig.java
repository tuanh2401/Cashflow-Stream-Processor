package com.cashflow.v3.config;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    private static final long RETRY_BACKOFF_INTERVAL_MS = 1000L;
    private static final long RETRY_MAX_ATTEMPTS = 2L;

    private final String transactionsTopic;
    private final String dltTopic;
    private final int partitions;
    private final int replicas;

    public KafkaConfig(
            @Value("${cashflow.kafka.topic.transactions:cashflow-transactions}") String transactionsTopic,
            @Value("${cashflow.kafka.topic.dlt:cashflow-transactions.DLT}") String dltTopic,
            @Value("${cashflow.kafka.topic.partitions:4}") int partitions,
            @Value("${cashflow.kafka.topic.replicas:1}") int replicas
    ) {
        if (transactionsTopic == null || transactionsTopic.isBlank()) {
            throw new IllegalArgumentException("transactionsTopic must not be null or blank");
        }
        if (dltTopic == null || dltTopic.isBlank()) {
            throw new IllegalArgumentException("dltTopic must not be null or blank");
        }
        if (transactionsTopic.equals(dltTopic)) {
            throw new IllegalArgumentException("dltTopic must differ from transactionsTopic");
        }
        if (partitions <= 0) {
            throw new IllegalArgumentException("partitions must be positive, got: " + partitions);
        }
        if (replicas <= 0) {
            throw new IllegalArgumentException("replicas must be positive, got: " + replicas);
        }
        this.transactionsTopic = transactionsTopic;
        this.dltTopic = dltTopic;
        this.partitions = partitions;
        this.replicas = replicas;
    }

    @Bean
    public NewTopic transactionsTopic() {
        return TopicBuilder.name(transactionsTopic)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    public NewTopic transactionsDltTopic() {
        return TopicBuilder.name(dltTopic)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    public Serializer<Object> createKeySerializer() {
        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(String.class, new StringSerializer());
        delegates.put(Object.class, new JacksonJsonSerializer<>().forKeys().noTypeInfo());
        return new DelegatingByTypeSerializer(delegates, true);
    }

    public Serializer<Object> createValueSerializer() {
        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(String.class, new StringSerializer());
        delegates.put(Object.class, new JacksonJsonSerializer<>().noTypeInfo());
        return new DelegatingByTypeSerializer(delegates, true);
    }

    @Bean
    public ProducerFactory<Object, Object> producerFactory(KafkaProperties kafkaProperties) {
        if (kafkaProperties == null) {
            throw new IllegalArgumentException("kafkaProperties must not be null");
        }
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties());
        props.remove(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG);
        props.remove(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);
        return new DefaultKafkaProducerFactory<>(
                props,
                this::createKeySerializer,
                this::createValueSerializer,
                false
        );
    }

    @Bean
    public KafkaTemplate<Object, Object> kafkaTemplate(ProducerFactory<Object, Object> producerFactory) {
        if (producerFactory == null) {
            throw new IllegalArgumentException("producerFactory must not be null");
        }
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(KafkaTemplate<Object, Object> kafkaTemplate) {
        if (kafkaTemplate == null) {
            throw new IllegalArgumentException("kafkaTemplate must not be null");
        }
        return new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(dltTopic, record.partition())
        );
    }

    @Bean
    public CommonErrorHandler kafkaErrorHandler(DeadLetterPublishingRecoverer recoverer) {
        if (recoverer == null) {
            throw new IllegalArgumentException("recoverer must not be null");
        }
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                recoverer,
                new FixedBackOff(RETRY_BACKOFF_INTERVAL_MS, RETRY_MAX_ATTEMPTS)
        );
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
        return errorHandler;
    }
}
