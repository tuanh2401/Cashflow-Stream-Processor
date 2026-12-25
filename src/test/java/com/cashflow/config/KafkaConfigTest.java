package com.cashflow.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.domain.Direction;
import com.cashflow.domain.TransactionEvent;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serializer;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;

class KafkaConfigTest {

    private KafkaConfig kafkaConfig;

    @BeforeEach
    void setUp() {
        kafkaConfig = new KafkaConfig("cashflow-transactions", "cashflow-transactions.DLT", 4, 1, 1000L, 2L);
    }

    @Test
    void topics_mainAndDlt_configuredWithFourPartitionsAndOneReplica() {
        NewTopic mainTopic = kafkaConfig.transactionsTopic();
        NewTopic dltTopic = kafkaConfig.transactionsDltTopic();

        assertThat(mainTopic.name()).isEqualTo("cashflow-transactions");
        assertThat(mainTopic.numPartitions()).isEqualTo(4);
        assertThat(mainTopic.replicationFactor()).isEqualTo((short) 1);

        assertThat(dltTopic.name()).isEqualTo("cashflow-transactions.DLT");
        assertThat(dltTopic.numPartitions()).isEqualTo(4);
        assertThat(dltTopic.replicationFactor()).isEqualTo((short) 1);
    }

    @Test
    void delegatingSerializers_supportRawByteArrayPoisonPillsAndTransactionEventJsonWithoutTypeHeaders() {
        try (Serializer<Object> valueSerializer = kafkaConfig.createValueSerializer();
             Serializer<Object> keySerializer = kafkaConfig.createKeySerializer()) {

            // Raw poison pill bytes MUST pass through untouched
            byte[] poisonBytes = "{malformed-json".getBytes(StandardCharsets.UTF_8);
            assertThat(valueSerializer.serialize("cashflow-transactions.DLT", poisonBytes)).isEqualTo(poisonBytes);
            assertThat(keySerializer.serialize("cashflow-transactions.DLT", poisonBytes)).isEqualTo(poisonBytes);

            // String accountId key
            byte[] keyBytes = keySerializer.serialize("cashflow-transactions", "ACC-001");
            assertThat(new String(keyBytes, StandardCharsets.UTF_8)).isEqualTo("ACC-001");

            // TransactionEvent JSON without __TypeId__ header
            TransactionEvent event = new TransactionEvent(
                    "TXN-1", "ACC-001", new BigDecimal("1500000000.00"),
                    LocalDateTime.of(2026, 12, 15, 8, 5, 0), "VND", Direction.OUT
            );
            RecordHeaders headers = new RecordHeaders();
            byte[] jsonBytes = valueSerializer.serialize("cashflow-transactions", headers, event);
            String json = new String(jsonBytes, StandardCharsets.UTF_8);
            assertThat(json).contains("\"transactionId\":\"TXN-1\"");
            assertThat(json).contains("\"accountId\":\"ACC-001\"");
            assertThat(headers.lastHeader("__TypeId__")).isNull();
        }
    }

    @Test
    void producerFactory_usesNonSharedSerializerSuppliersWithConfigureSerializersDisabled() {
        KafkaProperties props = new KafkaProperties();
        ProducerFactory<Object, Object> pf = kafkaConfig.producerFactory(props);
        KafkaTemplate<Object, Object> template = kafkaConfig.kafkaTemplate(pf);

        assertThat(pf).isInstanceOf(DefaultKafkaProducerFactory.class);
        assertThat(template).isNotNull();

        DefaultKafkaProducerFactory<Object, Object> dkpf = (DefaultKafkaProducerFactory<Object, Object>) pf;
        assertThat(dkpf.getKeySerializerSupplier()).isNotNull();
        assertThat(dkpf.getValueSerializerSupplier()).isNotNull();

        // Suppliers must produce fresh non-shared Serializer instances on every call
        try (Serializer<Object> k1 = dkpf.getKeySerializerSupplier().get();
             Serializer<Object> k2 = dkpf.getKeySerializerSupplier().get();
             Serializer<Object> v1 = dkpf.getValueSerializerSupplier().get();
             Serializer<Object> v2 = dkpf.getValueSerializerSupplier().get()) {
            assertThat(k1).isNotSameAs(k2);
            assertThat(v1).isNotSameAs(v2);
        }
    }

    @Test
    void errorHandlerAndDltRecoverer_routeFailedRecordToDltTopicOnSamePartition() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        DeadLetterPublishingRecoverer recoverer = kafkaConfig.deadLetterPublishingRecoverer(template);
        CommonErrorHandler errorHandler = kafkaConfig.kafkaErrorHandler(recoverer);
        assertThat(errorHandler).isInstanceOf(DefaultErrorHandler.class);

        ConsumerRecord<Object, Object> poisonRecord = new ConsumerRecord<>(
                "cashflow-transactions", 2, 42L, "ACC-001", "bad-payload".getBytes(StandardCharsets.UTF_8)
        );
        recoverer.accept(poisonRecord, new RuntimeException("Deserialization failed"));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(template).send(captor.capture());

        ProducerRecord<Object, Object> sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo("cashflow-transactions.DLT");
        assertThat(sent.partition()).isEqualTo(2);
    }

    @Test
    void constructor_invalidTopicOrPartitions_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new KafkaConfig("  ", "dlt", 4, 1, 1000L, 2L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "", 4, 1, 1000L, 2L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 0, 1, 1000L, 2L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 4, 0, 1000L, 2L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructor_customRetryProperties_storesValuesAndAllowsZeroRetries() {
        KafkaConfig custom = new KafkaConfig("cashflow-transactions", "cashflow-transactions.DLT", 4, 1, 500L, 4L);
        assertThat(custom.getRetryBackoffMs()).isEqualTo(500L);
        assertThat(custom.getRetryMaxAttempts()).isEqualTo(4L);

        KafkaConfig noRetry = new KafkaConfig("cashflow-transactions", "cashflow-transactions.DLT", 4, 1, 0L, 0L);
        assertThat(noRetry.getRetryBackoffMs()).isZero();
        assertThat(noRetry.getRetryMaxAttempts()).isZero();
    }

    @Test
    void constructor_negativeOrUnboundedRetryProperties_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 4, 1, -1L, 2L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 4, 1, 1000L, -1L))
                .isInstanceOf(IllegalArgumentException.class);
        // Long.MAX_VALUE equals FixedBackOff.UNLIMITED_ATTEMPTS -> would disable DLT routing
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 4, 1, 1000L, Long.MAX_VALUE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 4, 1, 1000L, 101L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 4, 1, 300_001L, 2L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void errorHandler_honorsConfiguredRetryMaxAttemptsBeforeRoutingToDlt() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> dltTemplate = mock(KafkaTemplate.class);
        when(dltTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        KafkaConfig oneRetryConfig = new KafkaConfig("cashflow-transactions", "cashflow-transactions.DLT", 4, 1, 0L, 1L);
        DeadLetterPublishingRecoverer recoverer = oneRetryConfig.deadLetterPublishingRecoverer(dltTemplate);
        DefaultErrorHandler handler = (DefaultErrorHandler) oneRetryConfig.kafkaErrorHandler(recoverer);

        ConsumerRecord<Object, Object> record = new ConsumerRecord<>("cashflow-transactions", 1, 10L, "ACC-1", "payload");
        Consumer<?, ?> consumer = mock(Consumer.class);
        when(consumer.partitionsFor(anyString(), any())).thenReturn(List.of(
                new PartitionInfo("cashflow-transactions.DLT", 0, null, null, null),
                new PartitionInfo("cashflow-transactions.DLT", 1, null, null, null)
        ));
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        RuntimeException transientFailure = new RuntimeException("Transient broker glitch");

        // Attempt 1 fails -> retries (1 retry allowed), NOT sent to DLT yet
        assertThatThrownBy(() -> handler.handleRemaining(transientFailure, List.of(record), consumer, container))
                .isInstanceOf(RuntimeException.class);
        verify(dltTemplate, never()).send(any(ProducerRecord.class));

        // Attempt 2 (the 1 configured retry) fails -> retries exhausted -> routed to DLT immediately
        handler.handleRemaining(transientFailure, List.of(record), consumer, container);
        verify(dltTemplate, times(1)).send(any(ProducerRecord.class));
    }
}
