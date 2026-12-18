package com.cashflow.v3.messaging;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cashflow.v3.domain.Direction;
import com.cashflow.v3.domain.TransactionEvent;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class TransactionKafkaProducerTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 15, 8, 5, 0);

    private KafkaTemplate<Object, Object> kafkaTemplate;
    private TransactionKafkaProducer producer;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        producer = new TransactionKafkaProducer(kafkaTemplate, "cashflow-transactions");
    }

    @Test
    void sendAndFlush_successfulAsyncPublish_usesAccountIdAsPartitionKey() {
        TransactionEvent event = new TransactionEvent(
                "TXN-1", "ACC-KEY-01", new BigDecimal("500000.00"), T0, "VND", Direction.OUT
        );
        when(kafkaTemplate.send("cashflow-transactions", "ACC-KEY-01", event))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        producer.send(event);
        assertThatCode(() -> producer.flush()).doesNotThrowAnyException();

        verify(kafkaTemplate).send("cashflow-transactions", "ACC-KEY-01", event);
        verify(kafkaTemplate).flush();
    }

    @Test
    void flush_whenAsyncCompletableFutureFailed_throwsKafkaPublishExceptionAndResetsErrorState() {
        TransactionEvent event1 = new TransactionEvent("TXN-1", "ACC-1", new BigDecimal("100.00"), T0, "VND", Direction.OUT);
        TransactionEvent event2 = new TransactionEvent("TXN-2", "ACC-2", new BigDecimal("200.00"), T0, "VND", Direction.OUT);

        when(kafkaTemplate.send("cashflow-transactions", "ACC-1", event1))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker unavailable")));
        when(kafkaTemplate.send("cashflow-transactions", "ACC-2", event2))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        producer.send(event1);
        producer.send(event2);

        assertThatThrownBy(() -> producer.flush())
                .isInstanceOf(KafkaPublishException.class)
                .hasMessageContaining("1")
                .hasCauseInstanceOf(RuntimeException.class);

        // Error state MUST be reset after flush() so next batch succeeds cleanly
        producer.send(event2);
        assertThatCode(() -> producer.flush()).doesNotThrowAnyException();
    }

    @Test
    void send_invalidEventOrConstructorArgs_throwIllegalArgumentException() {
        assertThatThrownBy(() -> new TransactionKafkaProducer(null, "topic"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TransactionKafkaProducer(kafkaTemplate, "  "))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> producer.send(null))
                .isInstanceOf(IllegalArgumentException.class);
        TransactionEvent blankAccount = new TransactionEvent("TXN-1", "  ", new BigDecimal("100.00"), T0, "VND", Direction.OUT);
        assertThatThrownBy(() -> producer.send(blankAccount))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void send_doesNotBlockSynchronouslyOnUncompletedFutureUntilFlush() {
        TransactionEvent event = new TransactionEvent("TXN-ASYNC", "ACC-ASYNC", new BigDecimal("100.00"), T0, "VND", Direction.OUT);
        CompletableFuture<SendResult<Object, Object>> pending = new CompletableFuture<>();
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(pending);

        // Must return immediately without blocking on pending.get()
        assertThatCode(() -> producer.send(event)).doesNotThrowAnyException();

        // Completing exceptionally during flush is caught by flush()
        pending.completeExceptionally(new RuntimeException("Network timeout"));
        assertThatThrownBy(() -> producer.flush())
                .isInstanceOf(KafkaPublishException.class);
    }

    @Test
    void resetFailureTracking_isolatesNextRunFromLateFailedFutureCallbackOfPriorRun() {
        TransactionEvent run1Event = new TransactionEvent("TXN-R1", "ACC-1", new BigDecimal("100.00"), T0, "VND", Direction.OUT);
        TransactionEvent run2Event = new TransactionEvent("TXN-R2", "ACC-2", new BigDecimal("200.00"), T0, "VND", Direction.OUT);

        CompletableFuture<SendResult<Object, Object>> lateRun1Future = new CompletableFuture<>();
        when(kafkaTemplate.send("cashflow-transactions", "ACC-1", run1Event)).thenReturn(lateRun1Future);
        when(kafkaTemplate.send("cashflow-transactions", "ACC-2", run2Event))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        // Run 1 sends an event whose future has not completed yet
        producer.send(run1Event);

        // Run 2 starts and resets failure tracking
        producer.resetFailureTracking();
        producer.send(run2Event);

        // Late failure callback from Run 1 arrives during Run 2
        lateRun1Future.completeExceptionally(new RuntimeException("Late broker failure from Run 1"));

        // Run 2 flush MUST NOT be poisoned by Run 1's late failure
        assertThatCode(() -> producer.flush()).doesNotThrowAnyException();
    }
}
