package com.example.reactivewebfluxdemo.config;

import io.micrometer.core.aop.TimedAspect;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configuration for Micrometer metrics and monitoring.
 *
 * This configuration demonstrates:
 * - Custom metrics registration
 * - JVM and system metrics
 * - Reactive streams metrics
 * - Performance monitoring
 * - @Timed annotation support
 */
@Configuration
public class MetricsConfig {

    /**
     * Enable @Timed annotation support for method-level metrics.
     * This allows automatic timing of methods annotated with @Timed.
     */
    @Bean
    public TimedAspect timedAspect(MeterRegistry registry) {
        return new TimedAspect(registry);
    }

    /**
     * Register JVM memory metrics.
     * Provides insights into JVM memory usage and garbage collection.
     */
    @Bean
    public JvmMemoryMetrics jvmMemoryMetrics() {
        return new JvmMemoryMetrics();
    }

    /**
     * Register JVM thread metrics.
     * Monitors thread pools, daemon threads, and thread states.
     * Crucial for reactive applications to monitor thread usage.
     */
    @Bean
    public JvmThreadMetrics jvmThreadMetrics() {
        return new JvmThreadMetrics();
    }

    /**
     * Register system processor metrics.
     * Monitors CPU usage and system load.
     */
    @Bean
    public ProcessorMetrics processorMetrics() {
        return new ProcessorMetrics();
    }
}
