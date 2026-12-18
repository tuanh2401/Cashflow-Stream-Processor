package com.cashflow.v3.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.TransactionEvent;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serializer;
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

class KafkaConfigTest {

    private KafkaConfig kafkaConfig;

    @BeforeEach
    void setUp() {
        kafkaConfig = new KafkaConfig("cashflow-transactions", "cashflow-transactions.DLT", 4, 1);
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
        assertThatThrownBy(() -> new KafkaConfig("  ", "dlt", 4, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "", 4, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaConfig("main", "dlt", 4, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
