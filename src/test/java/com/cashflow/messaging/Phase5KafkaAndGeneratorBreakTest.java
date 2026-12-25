package com.cashflow.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.config.KafkaConfig;
import com.cashflow.config.RuleConfigCache;
import com.cashflow.domain.Direction;
import com.cashflow.domain.LimitConfig;
import com.cashflow.domain.RuleCode;
import com.cashflow.domain.TransactionEvent;
import com.cashflow.generator.MockTransactionGenerator;
import com.cashflow.processor.BatchStateManager;
import com.cashflow.processor.BatchStatus;
import com.cashflow.processor.TransactionProcessor;
import com.cashflow.repository.AlertEventBatchRepository;
import com.cashflow.repository.AuditLogRepository;
import com.cashflow.repository.LimitConfigRepository;
import com.cashflow.rule.RuleEngine;
import com.cashflow.rule.SingleLimitRule;
import com.cashflow.state.BoundedIdempotencyStore;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

class Phase5KafkaAndGeneratorBreakTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 12, 0);

    @Test
    void producer_whenFlushItselfThrows_stillResetsFailureTrackingForNextBatch() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        TransactionKafkaProducer producer = new TransactionKafkaProducer(template, "cashflow-transactions");

        TransactionEvent event = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("100.00"), T0, "VND", Direction.OUT);
        when(template.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Async fail")))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        doThrow(new RuntimeException("Broker flush timeout"))
                .doNothing()
                .when(template).flush();

        producer.send(event);
        assertThatThrownBy(producer::flush)
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Broker flush timeout");

        // Next batch must NOT see stale failure from previous aborted flush
        producer.send(event);
        assertThatCode(producer::flush).doesNotThrowAnyException();
    }

    @Test
    void producer_synchronousSendFailure_throwsKafkaPublishExceptionWithoutPoisoningNextFlush() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        TransactionKafkaProducer producer = new TransactionKafkaProducer(template, "cashflow-transactions");

        TransactionEvent event = new TransactionEvent("TXN-SYNC", "ACC-1", new BigDecimal("100.00"), T0, "VND", Direction.OUT);
        when(template.send(anyString(), anyString(), any()))
                .thenThrow(new IllegalStateException("Producer closed"));

        assertThatThrownBy(() -> producer.send(event))
                .isInstanceOf(KafkaPublishException.class)
                .hasCauseInstanceOf(IllegalStateException.class);

        // Even WITHOUT calling resetFailureTracking(), synchronous failure must not poison a subsequent flush()
        doNothing().when(template).flush();
        assertThatCode(producer::flush).doesNotThrowAnyException();
    }

    @Test
    void producer_concurrentSendsWithMixedFailures_reportsExactFailureCountOnFlush() throws Exception {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        TransactionKafkaProducer producer = new TransactionKafkaProducer(template, "cashflow-transactions");

        when(template.send(anyString(), anyString(), any())).thenAnswer(inv -> {
            TransactionEvent ev = inv.getArgument(2);
            if (ev.transactionId().endsWith("-FAIL")) {
                return CompletableFuture.failedFuture(new RuntimeException("Simulated broker reject"));
            }
            return CompletableFuture.completedFuture(mock(SendResult.class));
        });

        int threads = 4;
        int failsPerThread = 5;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        go.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < 25; i++) {
                        String id = (i < failsPerThread) ? "TXN-" + tid + "-" + i + "-FAIL" : "TXN-" + tid + "-" + i;
                        producer.send(new TransactionEvent(id, "ACC-" + tid, new BigDecimal("100.00"), T0, "VND", Direction.OUT));
                    }
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThatThrownBy(producer::flush)
                .isInstanceOf(KafkaPublishException.class)
                .hasMessageContaining("20");
    }

    @Test
    void endToEndPoisonPillInMixedBatch_onlyPoisonPillGoesToDltAndValidRecordsCompleteBatch() {
        KafkaConfig kafkaConfig = new KafkaConfig("cashflow-transactions", "cashflow-transactions.DLT", 4, 1, 1000L, 2L);

        // 1. Setup real serializer & ErrorHandlingDeserializer(JacksonJsonDeserializer)
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class.getName());
        consumerProps.put("spring.json.value.default.type", TransactionEvent.class.getName());
        consumerProps.put("spring.json.use.type.headers", false);
        consumerProps.put("spring.json.trusted.packages", "com.cashflow.domain");

        // 2. Setup real TransactionProcessor + BatchStateManager + Consumer + DefaultErrorHandler + DLT Recoverer
        LimitConfigRepository limitRepo = mock(LimitConfigRepository.class);
        when(limitRepo.findAll()).thenReturn(List.of(LimitConfig.builder()
                .ruleCode(RuleCode.SINGLE_LIMIT)
                .thresholdAmount(new BigDecimal("1000000000.00"))
                .enabled(true)
                .updatedAt(T0)
                .build()));
        RuleConfigCache cache = new RuleConfigCache(limitRepo);
        cache.reload();

        AlertEventBatchRepository alertRepo = mock(AlertEventBatchRepository.class);
        when(alertRepo.batchInsert(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());
        BatchStateManager stateManager = new BatchStateManager(mock(AuditLogRepository.class));
        TransactionProcessor processor = new TransactionProcessor(
                stateManager,
                new BoundedIdempotencyStore(10_000),
                new RuleEngine(List.of(new SingleLimitRule()), cache),
                alertRepo,
                "08:00:00",
                "09:00:00",
                60,
                10_000,
                1_000,
                2,
                0L
        );
        TransactionKafkaConsumer kafkaConsumer = new TransactionKafkaConsumer(processor);

        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> dltTemplate = mock(KafkaTemplate.class);
        when(dltTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        DeadLetterPublishingRecoverer recoverer = kafkaConfig.deadLetterPublishingRecoverer(dltTemplate);
        DefaultErrorHandler errorHandler = (DefaultErrorHandler) kafkaConfig.kafkaErrorHandler(recoverer);

        TransactionEvent valid1 = new TransactionEvent("TXN-V1", "ACC-1", new BigDecimal("1500000000.00"), T0, "VND", Direction.OUT);
        TransactionEvent valid2 = new TransactionEvent("TXN-V2", "ACC-2", new BigDecimal("500000.00"), T0.plusSeconds(1), "VND", Direction.OUT);
        byte[] rawPoison = "{corrupted-json!!!".getBytes(StandardCharsets.UTF_8);

        ConsumerRecord<Object, Object> rec1;
        ConsumerRecord<Object, Object> recPoison;
        ConsumerRecord<Object, Object> rec2;

        try (Serializer<Object> valueSerializer = kafkaConfig.createValueSerializer();
             ErrorHandlingDeserializer<TransactionEvent> valueDeser = new ErrorHandlingDeserializer<>()) {
            valueDeser.configure(consumerProps, false);

            RecordHeaders h1 = new RecordHeaders();
            byte[] b1 = valueSerializer.serialize("cashflow-transactions", h1, valid1);
            TransactionEvent d1 = valueDeser.deserialize("cashflow-transactions", h1, b1);
            rec1 = new ConsumerRecord<>("cashflow-transactions", 3, 100L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
                    0, b1.length, "ACC-1", d1, h1, Optional.empty());

            RecordHeaders hp = new RecordHeaders();
            TransactionEvent dp = valueDeser.deserialize("cashflow-transactions", hp, rawPoison);
            assertThat(dp).isNull();
            assertThat(hp.lastHeader(KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER)).isNotNull();
            recPoison = new ConsumerRecord<>("cashflow-transactions", 3, 101L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
                    0, rawPoison.length, "ACC-POISON", dp, hp, Optional.empty());

            RecordHeaders h2 = new RecordHeaders();
            byte[] b2 = valueSerializer.serialize("cashflow-transactions", h2, valid2);
            TransactionEvent d2 = valueDeser.deserialize("cashflow-transactions", h2, b2);
            rec2 = new ConsumerRecord<>("cashflow-transactions", 3, 102L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
                    0, b2.length, "ACC-2", d2, h2, Optional.empty());
        }

        // Start batch expecting the 2 valid transactions
        stateManager.tryStartBatch("BATCH-POISON", 2, processor::resetState);

        List<ConsumerRecord<Object, Object>> pollBatch = List.of(rec1, recPoison, rec2);
        BatchListenerFailedException thrown = null;
        try {
            kafkaConsumer.consumeBatch(pollBatch);
        } catch (BatchListenerFailedException ex) {
            thrown = ex;
        }
        assertThat(thrown).isNotNull();
        assertThat(thrown.getRecord()).isSameAs(recPoison);

        // Invoke real Spring Kafka DefaultErrorHandler.handleBatch(...) as container does
        TopicPartition tp = new TopicPartition("cashflow-transactions", 3);
        Map<TopicPartition, List<ConsumerRecord<Object, Object>>> recordMap = new LinkedHashMap<>();
        recordMap.put(tp, pollBatch);
        ConsumerRecords<Object, Object> consumerRecords = new ConsumerRecords<>(recordMap);

        final BatchListenerFailedException failure = thrown;
        Consumer<?, ?> mockKafkaClient = mock(Consumer.class);
        List<PartitionInfo> dltPartitions = List.of(
                new PartitionInfo("cashflow-transactions.DLT", 0, null, null, null),
                new PartitionInfo("cashflow-transactions.DLT", 1, null, null, null),
                new PartitionInfo("cashflow-transactions.DLT", 2, null, null, null),
                new PartitionInfo("cashflow-transactions.DLT", 3, null, null, null)
        );
        when(mockKafkaClient.partitionsFor("cashflow-transactions.DLT", java.time.Duration.ofSeconds(5)))
                .thenReturn(dltPartitions);
        when(mockKafkaClient.partitionsFor(anyString(), any())).thenReturn(dltPartitions);
        MessageListenerContainer mockContainer = mock(MessageListenerContainer.class);
        when(mockContainer.getContainerProperties()).thenReturn(new ContainerProperties("cashflow-transactions"));
        // DefaultErrorHandler recovers offset 101 -> DLT, commits 102, seeks to 102, and signals container via Seek exception
        assertThatThrownBy(() -> errorHandler.handleBatchAndReturnRemaining(
                failure, consumerRecords, mockKafkaClient, mockContainer, () -> {}
        )).isInstanceOf(org.springframework.kafka.KafkaException.class)
                .hasMessageContaining("Seek to current after exception");

        // ONLY the single poison pill record (offset 101) with its raw byte[] must be sent to .DLT
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<Object, Object>> dltCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(dltTemplate, times(1)).send(dltCaptor.capture());
        ProducerRecord<Object, Object> dltSent = dltCaptor.getValue();
        assertThat(dltSent.topic()).isEqualTo("cashflow-transactions.DLT");
        assertThat(dltSent.partition()).isEqualTo(3);
        assertThat(dltSent.value()).isEqualTo(rawPoison);

        // Consumer MUST have been sought precisely to offset 102 (rec2), skipping poison pill 101
        verify(mockKafkaClient).seek(tp, 102L);

        // Container polls from sought offset 102 and delivers rec2 -> batch completes cleanly!
        kafkaConsumer.consumeBatch(List.of(rec2));
        assertThat(stateManager.getSnapshot().status()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(stateManager.getSnapshot().processedCount()).isEqualTo(2);
        assertThat(stateManager.getSnapshot().alertCount()).isEqualTo(1);
    }

    @Test
    void poisonPillArrivingWhileIdle_stillThrowsBatchListenerFailedExceptionForDltRouting() {
        BatchStateManager stateManager = new BatchStateManager(mock(AuditLogRepository.class));
        assertThat(stateManager.isRunning()).isFalse();

        TransactionProcessor processor = new TransactionProcessor(
                stateManager,
                new BoundedIdempotencyStore(1_000),
                new RuleEngine(List.of(), mock(RuleConfigCache.class)),
                mock(AlertEventBatchRepository.class),
                "08:00:00", "09:00:00", 60, 1_000, 100, 2, 0L
        );
        TransactionKafkaConsumer kafkaConsumer = new TransactionKafkaConsumer(processor);

        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class.getName());
        consumerProps.put("spring.json.value.default.type", TransactionEvent.class.getName());
        consumerProps.put("spring.json.use.type.headers", false);

        RecordHeaders hp = new RecordHeaders();
        byte[] rawPoison = "not-json".getBytes(StandardCharsets.UTF_8);
        try (ErrorHandlingDeserializer<TransactionEvent> valueDeser = new ErrorHandlingDeserializer<>()) {
            valueDeser.configure(consumerProps, false);
            valueDeser.deserialize("cashflow-transactions", hp, rawPoison);
        }
        ConsumerRecord<Object, Object> recPoison = new ConsumerRecord<>(
                "cashflow-transactions", 0, 1L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
                0, rawPoison.length, "ACC-IDLE", null, hp, Optional.empty()
        );

        assertThatThrownBy(() -> kafkaConsumer.consumeBatch(List.of(recPoison)))
                .isInstanceOf(BatchListenerFailedException.class);
    }

    @Test
    void kafkaConfig_sameTopicForMainAndDlt_rejectedToPreventInfiniteLoop() {
        assertThatThrownBy(() -> new KafkaConfig("same-topic", "same-topic", 4, 1, 1000L, 2L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void mockGenerator_highVolumeStreaming100kEvents_completesFastWithBoundedIds() {
        MockTransactionGenerator generator = new MockTransactionGenerator();
        AtomicLong count = new AtomicLong(0);

        long emitted = generator.generateAndStream(100_000, "PERF", event -> {
            count.incrementAndGet();
            if (event.transactionId().length() > 100 || event.accountId().length() > 100) {
                throw new AssertionError("Generated ID exceeded VARCHAR(100) limit");
            }
        });

        assertThat(emitted).isEqualTo(100_000L);
        assertThat(count.get()).isEqualTo(100_000L);

        assertThatThrownBy(() -> generator.generateAndStream(10, "P".repeat(61), e -> {}))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
