package com.cashflow.v2.service;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

class BatchStateManagerTest {

    @Test
    void shouldDetectDuplicateTransactionIds() {
        BatchStateManager manager = new BatchStateManager(1000);
        manager.resetForNewBatch("BATCH-1", 10);

        assertThat(manager.markTransactionIfNew("TX-1")).isTrue();
        assertThat(manager.markTransactionIfNew("TX-1")).isFalse();
        assertThat(manager.markTransactionIfNew("TX-2")).isTrue();
    }

    @Test
    void shouldEnforceUpperBoundOnIdempotencyMemory() {
        int maxSize = 128; // 64 shards * 2 per shard
        BatchStateManager manager = new BatchStateManager(maxSize);
        manager.resetForNewBatch("BATCH-1", 500);

        for (int i = 0; i < 500; i++) {
            manager.markTransactionIfNew("TX-" + i);
        }

        assertThat(manager.getIdempotencyStoreSize()).isLessThanOrEqualTo(maxSize);
    }

    @Test
    void shouldResetAllStateCleanlyBetweenBatches() {
        BatchStateManager manager = new BatchStateManager(1000);
        manager.resetForNewBatch("BATCH-1", 2);
        manager.markTransactionIfNew("TX-1");
        manager.getOrCreateAccountState("ACC-1").addOut(new BigDecimal("1000.00"));
        manager.incrementProcessed();
        manager.addAlerts(1);

        manager.resetForNewBatch("BATCH-2", 5);

        assertThat(manager.getBatchName()).isEqualTo("BATCH-2");
        assertThat(manager.getProcessedCount()).isZero();
        assertThat(manager.getAlertCount()).isZero();
        assertThat(manager.getActiveAccountCount()).isZero();
        assertThat(manager.getIdempotencyStoreSize()).isZero();
        assertThat(manager.markTransactionIfNew("TX-1")).isTrue();
    }
}
