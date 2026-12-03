package com.cashflow.v2.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;

/**
 * Configures async executor for non-blocking mock transaction streaming.
 */
@EnableAsync
@Configuration
public class AsyncConfig {

    @Bean(name = "auditProducerExecutor")
    public Executor auditProducerExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(2);
        executor.setMaxPoolSize(4);
        executor.setQueueCapacity(16);
        executor.setThreadNamePrefix("audit-producer-");
        executor.initialize();
        return executor;
    }
}
