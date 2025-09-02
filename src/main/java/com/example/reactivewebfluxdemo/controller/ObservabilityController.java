package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.service.ReactiveObservabilityService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * REST Controller demonstrating reactive observability features.
 *
 * This controller shows:
 * - Logging reactive pipelines
 * - Checkpointing for debugging
 * - Custom metrics collection
 * - Performance monitoring
 * - Thread usage tracking
 */
@RestController
@RequestMapping("/observability")
@RequiredArgsConstructor
public class ObservabilityController {

    private final ReactiveObservabilityService observabilityService;

    /**
     * GET /observability/logging - Demonstrates logging in reactive pipelines
     * Check application logs to see pipeline logging in action
     */
    @GetMapping("/logging")
    public Flux<String> demonstrateLogging() {
        return observabilityService.demonstrateLogging();
    }

    /**
     * GET /observability/checkpointing?input=test - Demonstrates checkpointing for debugging
     * Use input="error" to see checkpoint error reporting
     */
    @GetMapping("/checkpointing")
    public Mono<String> demonstrateCheckpointing(@RequestParam String input) {
        return observabilityService.demonstrateCheckpointing(input);
    }

    /**
     * GET /observability/metrics?items=item1,item2,item3 - Demonstrates custom metrics collection
     * Check /actuator/metrics to see custom metrics
     */
    @GetMapping("/metrics")
    public Flux<String> demonstrateMetrics(@RequestParam List<String> items) {
        return observabilityService.demonstrateMetrics(items);
    }

    /**
     * GET /observability/performance?input=test - Demonstrates performance monitoring
     * Check /actuator/metrics for timing metrics
     */
    @GetMapping("/performance")
    public Mono<String> demonstratePerformanceMonitoring(@RequestParam String input) {
        return observabilityService.demonstratePerformanceMonitoring(input);
    }

    /**
     * GET /observability/threads - Demonstrates thread usage tracking
     * Check logs to see thread switching in reactive operations
     */
    @GetMapping("/threads")
    public Flux<String> demonstrateThreadTracking() {
        return observabilityService.demonstrateThreadTracking();
    }

    /**
     * GET /observability/comprehensive?inputs=item1,item2,error,item4 - Comprehensive observability demo
     * Demonstrates all observability techniques combined
     */
    @GetMapping("/comprehensive")
    public Flux<String> demonstrateComprehensiveObservability(@RequestParam List<String> inputs) {
        return observabilityService.demonstrateComprehensiveObservability(inputs);
    }

    /**
     * GET /observability/gauges - Demonstrates reactive stream monitoring with custom gauges
     * Check /actuator/metrics for gauge metrics
     */
    @GetMapping(value = "/gauges", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> demonstrateGauges() {
        return observabilityService.demonstrateGauges();
    }

    /**
     * GET /observability/system-info - Get system and JVM information for monitoring
     * Useful for understanding the runtime environment
     */
    @GetMapping("/system-info")
    public Mono<SystemInfo> getSystemInfo() {
        Runtime runtime = Runtime.getRuntime();
        return Mono.just(new SystemInfo(
                runtime.availableProcessors(),
                runtime.totalMemory(),
                runtime.freeMemory(),
                runtime.maxMemory(),
                Thread.activeCount(),
                System.getProperty("java.version"),
                System.getProperty("java.vm.name")
        ));
    }

    /**
     * GET /observability/health-check - Custom health check endpoint
     * Demonstrates reactive health checking
     */
    @GetMapping("/health-check")
    public Mono<HealthStatus> performHealthCheck() {
        return Mono.fromCallable(() -> {
                    // Simulate health checks
                    boolean databaseHealthy = checkDatabaseHealth();
                    boolean externalServicesHealthy = checkExternalServicesHealth();
                    long responseTime = System.currentTimeMillis();

                    return new HealthStatus(
                            databaseHealthy && externalServicesHealthy,
                            databaseHealthy,
                            externalServicesHealthy,
                            responseTime,
                            "Reactive application health check"
                    );
                })
                .doOnNext(status -> System.out.println("Health check performed: " + status.isHealthy()));
    }

    // Helper methods for health checks
    private boolean checkDatabaseHealth() {
        // Simulate database health check
        try {
            Thread.sleep(10); // Simulate DB call
            return Math.random() > 0.1; // 90% success rate
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private boolean checkExternalServicesHealth() {
        // Simulate external service health check
        try {
            Thread.sleep(5); // Simulate external call
            return Math.random() > 0.05; // 95% success rate
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // DTO classes

    public static class SystemInfo {
        private final int availableProcessors;
        private final long totalMemory;
        private final long freeMemory;
        private final long maxMemory;
        private final int activeThreads;
        private final String javaVersion;
        private final String jvmName;

        public SystemInfo(int availableProcessors, long totalMemory, long freeMemory,
                         long maxMemory, int activeThreads, String javaVersion, String jvmName) {
            this.availableProcessors = availableProcessors;
            this.totalMemory = totalMemory;
            this.freeMemory = freeMemory;
            this.maxMemory = maxMemory;
            this.activeThreads = activeThreads;
            this.javaVersion = javaVersion;
            this.jvmName = jvmName;
        }

        // Getters
        public int getAvailableProcessors() { return availableProcessors; }
        public long getTotalMemory() { return totalMemory; }
        public long getFreeMemory() { return freeMemory; }
        public long getMaxMemory() { return maxMemory; }
        public int getActiveThreads() { return activeThreads; }
        public String getJavaVersion() { return javaVersion; }
        public String getJvmName() { return jvmName; }
    }

    public static class HealthStatus {
        private final boolean healthy;
        private final boolean databaseHealthy;
        private final boolean externalServicesHealthy;
        private final long timestamp;
        private final String message;

        public HealthStatus(boolean healthy, boolean databaseHealthy, boolean externalServicesHealthy,
                           long timestamp, String message) {
            this.healthy = healthy;
            this.databaseHealthy = databaseHealthy;
            this.externalServicesHealthy = externalServicesHealthy;
            this.timestamp = timestamp;
            this.message = message;
        }

        // Getters
        public boolean isHealthy() { return healthy; }
        public boolean isDatabaseHealthy() { return databaseHealthy; }
        public boolean isExternalServicesHealthy() { return externalServicesHealthy; }
        public long getTimestamp() { return timestamp; }
        public String getMessage() { return message; }
    }
}
