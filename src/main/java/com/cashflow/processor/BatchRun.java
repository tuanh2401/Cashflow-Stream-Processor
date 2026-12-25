package com.cashflow.processor;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

final class BatchRun {

    final long generation;
    final String batchName;
    final long expectedTransactions;
    final long startNanos;
    final LocalDateTime startedAt;
    final AtomicLong processedCount = new AtomicLong(0);
    final AtomicLong skippedCount = new AtomicLong(0);
    final AtomicLong alertCount = new AtomicLong(0);
    final AtomicLong totalSeenCount = new AtomicLong(0);
    final AtomicBoolean finalized = new AtomicBoolean(false);
    final ReentrantReadWriteLock outcomeLock = new ReentrantReadWriteLock();

    volatile BatchStatus status;
    volatile boolean acceptingEvents;
    volatile long finalElapsedMs;
    volatile LocalDateTime completedAt;
    volatile String failureReason;

    BatchRun(long generation, String batchName, long expectedTransactions, boolean acceptingEvents) {
        this.generation = generation;
        this.batchName = batchName;
        this.expectedTransactions = expectedTransactions;
        this.startNanos = System.nanoTime();
        this.startedAt = LocalDateTime.now();
        this.status = BatchStatus.RUNNING;
        this.acceptingEvents = acceptingEvents;
    }

    private BatchRun() {
        this.generation = 0L;
        this.batchName = null;
        this.expectedTransactions = 0L;
        this.startNanos = 0L;
        this.startedAt = null;
        this.status = BatchStatus.IDLE;
        this.acceptingEvents = false;
    }

    static BatchRun idle() {
        return new BatchRun();
    }
}
