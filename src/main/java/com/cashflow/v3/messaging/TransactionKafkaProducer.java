package com.cashflow.v3.messaging;

import com.cashflow.v3.domain.TransactionEvent;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TransactionKafkaProducer {

    private static final long MAX_PER_RECORD_ERROR_LOGS = 5L;

    private static final class FailureTracker {
        private final AtomicLong failedCount = new AtomicLong(0);
        private final AtomicReference<Throwable> firstFailure = new AtomicReference<>();
    }

    private final KafkaTemplate<Object, Object> kafkaTemplate;
    private final String topic;
    private final AtomicReference<FailureTracker> currentTracker = new AtomicReference<>(new FailureTracker());

    public TransactionKafkaProducer(
            KafkaTemplate<Object, Object> kafkaTemplate,
            @Value("${cashflow.kafka.topic.transactions:cashflow-transactions}") String topic
    ) {
        if (kafkaTemplate == null) {
            throw new IllegalArgumentException("kafkaTemplate must not be null");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be null or blank");
        }
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public void send(TransactionEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("event must not be null");
        }
        if (event.accountId() == null || event.accountId().isBlank()) {
            throw new IllegalArgumentException("event.accountId must not be null or blank");
        }

        // Pin callback mutations to this run's isolated tracker so late callbacks from a prior run
        // can never poison a subsequent run after resetFailureTracking() or flush().
        final FailureTracker tracker = currentTracker.get();
        final String partitionKey = event.accountId().strip();
        try {
            CompletableFuture<SendResult<Object, Object>> future =
                    kafkaTemplate.send(topic, partitionKey, event);
            if (future != null) {
                future.whenComplete((result, ex) -> {
                    if (ex != null) {
                        // Record cause BEFORE incrementing count so flush() never observes failures > 0 with null cause
                        tracker.firstFailure.compareAndSet(null, ex);
                        long count = tracker.failedCount.incrementAndGet();
                        if (count <= MAX_PER_RECORD_ERROR_LOGS) {
                            log.error("Async Kafka publish failed (#{}) for transactionId={}, accountId={}",
                                    count, event.transactionId(), event.accountId(), ex);
                        }
                    }
                });
            }
        } catch (RuntimeException ex) {
            throw new KafkaPublishException("Synchronous Kafka publish error on topic '" + topic + "'", ex);
        }
    }

    public void flush() {
        FailureTracker tracker = currentTracker.get();
        try {
            kafkaTemplate.flush();
        } finally {
            currentTracker.compareAndSet(tracker, new FailureTracker());
        }
        long failures = tracker.failedCount.get();
        Throwable cause = tracker.firstFailure.get();
        if (failures > 0L) {
            log.error("Kafka flush completed with {} failed publish(es) on topic '{}'", failures, topic, cause);
            throw new KafkaPublishException(
                    "Failed to publish " + failures + " transaction(s) to Kafka topic '" + topic + "'",
                    cause
            );
        }
    }

    public void resetFailureTracking() {
        currentTracker.set(new FailureTracker());
    }
}
