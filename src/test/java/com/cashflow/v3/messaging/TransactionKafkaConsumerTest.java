package com.cashflow.v3.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.TransactionEvent;
import com.cashflow.v3.processor.TransactionProcessor;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;

class TransactionKafkaConsumerTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 10, 0);

    @Test
    void consumeBatch_validRecords_extractsEventsAndDelegatesToTransactionProcessor() {
        TransactionProcessor processor = mock(TransactionProcessor.class);
        TransactionKafkaConsumer consumer = new TransactionKafkaConsumer(processor);
        TransactionEvent event = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1000.00"), T0, "VND", Direction.OUT);
        ConsumerRecord<Object, Object> record = new ConsumerRecord<>("cashflow-transactions", 0, 0L, "ACC-1", event);

        consumer.consumeBatch(List.of(record));

        verify(processor).processBatch(List.of(event));
    }

    @Test
    void consumeBatch_poisonPillInMiddleOfBatch_flushesPrecedingValidRecordsAndThrowsBatchListenerFailedException() {
        TransactionProcessor processor = mock(TransactionProcessor.class);
        TransactionKafkaConsumer consumer = new TransactionKafkaConsumer(processor);

        TransactionEvent valid1 = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("1000.00"), T0, "VND", Direction.OUT);
        TransactionEvent valid2 = new TransactionEvent("TXN-2", "ACC-2", new BigDecimal("2000.00"), T0, "VND", Direction.OUT);

        ConsumerRecord<Object, Object> rec1 = new ConsumerRecord<>("cashflow-transactions", 1, 10L, "ACC-1", valid1);

        RecordHeaders poisonHeaders = new RecordHeaders();
        byte[] rawPoison = "{bad-json".getBytes(StandardCharsets.UTF_8);
        SerializationUtils.deserializationException(poisonHeaders, rawPoison, new RuntimeException("Malformed JSON"), false);
        ConsumerRecord<Object, Object> poisonRec = new ConsumerRecord<>(
                "cashflow-transactions", 1, 11L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
                0, rawPoison.length, "ACC-BAD", null, poisonHeaders, java.util.Optional.empty()
        );

        ConsumerRecord<Object, Object> rec2 = new ConsumerRecord<>("cashflow-transactions", 1, 12L, "ACC-2", valid2);

        assertThatThrownBy(() -> consumer.consumeBatch(List.of(rec1, poisonRec, rec2)))
                .isInstanceOf(BatchListenerFailedException.class)
                .satisfies(ex -> {
                    BatchListenerFailedException blfe = (BatchListenerFailedException) ex;
                    assertThat(blfe.getRecord()).isSameAs(poisonRec);
                    assertThat(blfe.getCause()).isInstanceOf(DeserializationException.class);
                });

        // Preceding valid record MUST be processed before throwing for poisonRec; rec2 waits for seek(i+1)
        verify(processor).processBatch(List.of(valid1));
    }

    @Test
    void consumeBatch_keyPoisonPill_throwsBatchListenerFailedExceptionForDltRouting() {
        TransactionProcessor processor = mock(TransactionProcessor.class);
        TransactionKafkaConsumer consumer = new TransactionKafkaConsumer(processor);

        RecordHeaders keyPoisonHeaders = new RecordHeaders();
        byte[] badKeyBytes = new byte[]{0x01, 0x02};
        SerializationUtils.deserializationException(keyPoisonHeaders, badKeyBytes, new RuntimeException("Bad key"), true);
        TransactionEvent validVal = new TransactionEvent("TXN-K", "ACC-K", new BigDecimal("1000.00"), T0, "VND", Direction.OUT);
        ConsumerRecord<Object, Object> badKeyRec = new ConsumerRecord<>(
                "cashflow-transactions", 2, 20L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
                badKeyBytes.length, 0, null, validVal, keyPoisonHeaders, java.util.Optional.empty()
        );

        assertThatThrownBy(() -> consumer.consumeBatch(List.of(badKeyRec)))
                .isInstanceOf(BatchListenerFailedException.class)
                .satisfies(ex -> assertThat(((BatchListenerFailedException) ex).getRecord()).isSameAs(badKeyRec));

        verify(processor, never()).processBatch(anyList());
    }

    @Test
    void consumeBatch_spoofedForeignDeserializationHeader_ignoredSafelyWithoutCrashingBatch() {
        TransactionProcessor processor = mock(TransactionProcessor.class);
        TransactionKafkaConsumer consumer = new TransactionKafkaConsumer(processor);

        RecordHeaders spoofedHeaders = new RecordHeaders();
        spoofedHeaders.add(new RecordHeader(
                KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER,
                "spoofed-attack-payload".getBytes(StandardCharsets.UTF_8)
        ));
        TransactionEvent validEvent = new TransactionEvent("TXN-SAFE", "ACC-SAFE", new BigDecimal("1000.00"), T0, "VND", Direction.OUT);
        ConsumerRecord<Object, Object> record = new ConsumerRecord<>(
                "cashflow-transactions", 0, 5L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
                0, 0, "ACC-SAFE", validEvent, spoofedHeaders, java.util.Optional.empty()
        );

        consumer.consumeBatch(List.of(record));

        verify(processor).processBatch(List.of(validEvent));
    }

    @Test
    void consumeBatch_nullOrEmptyBatch_skipsProcessorCall() {
        TransactionProcessor processor = mock(TransactionProcessor.class);
        TransactionKafkaConsumer consumer = new TransactionKafkaConsumer(processor);

        consumer.consumeBatch(null);
        consumer.consumeBatch(List.of());

        verify(processor, never()).processBatch(anyList());
    }

    @Test
    void constructor_nullProcessor_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new TransactionKafkaConsumer(null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
