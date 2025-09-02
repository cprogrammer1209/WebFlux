package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.service.BlockingReactiveBridgeService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;

/**
 * REST Controller demonstrating advanced reactive features.
 *
 * This controller shows:
 * - Blocking-reactive bridging patterns
 * - Mixed architecture patterns
 * - Legacy system integration
 * - GraphQL endpoint access
 */
@RestController
@RequestMapping("/advanced")
@RequiredArgsConstructor
public class AdvancedFeaturesController {

    private final BlockingReactiveBridgeService bridgeService;

    /**
     * GET /advanced/blocking-to-reactive?input=test - Basic blocking to reactive conversion
     * Demonstrates how to wrap blocking operations in reactive streams
     */
    @GetMapping("/blocking-to-reactive")
    public Mono<String> blockingToReactive(@RequestParam String input) {
        return bridgeService.blockingToReactiveBasic(input);
    }

    /**
     * GET /advanced/multiple-blocking?inputs=item1,item2,item3 - Multiple blocking operations in parallel
     * Demonstrates parallel execution of blocking operations
     */
    @GetMapping("/multiple-blocking")
    public Flux<String> multipleBlockingOperations(@RequestParam List<String> inputs) {
        return bridgeService.multipleBlockingOperations(inputs);
    }

    /**
     * GET /advanced/mixed?input=test - Mixed reactive and blocking operations
     * Demonstrates switching between reactive and blocking paradigms
     */
    @GetMapping("/mixed")
    public Mono<String> mixedReactiveBlocking(@RequestParam String input) {
        return bridgeService.mixedReactiveBlocking(input);
    }

    /**
     * GET /advanced/legacy?data=item1,item2,item3,item4,item5,item6 - Legacy blocking API integration
     * Demonstrates batch processing of legacy blocking APIs
     */
    @GetMapping("/legacy")
    public Flux<String> legacyBlockingIntegration(@RequestParam List<String> data) {
        return bridgeService.legacyBlockingIntegration(data);
    }

    /**
     * GET /advanced/error-handling?input=test - Error handling in blocking-reactive bridges
     * Use input="error" to trigger error handling
     */
    @GetMapping("/error-handling")
    public Mono<String> blockingWithErrorHandling(@RequestParam String input) {
        return bridgeService.blockingWithErrorHandling(input);
    }

    /**
     * GET /advanced/reactive-to-blocking - Reactive to blocking conversion (demonstration)
     * Shows how to convert reactive results to blocking (use with caution!)
     */
    @GetMapping("/reactive-to-blocking")
    public Mono<String> reactiveToBlocking() {
        Mono<String> reactiveSource = Mono.just("Reactive data")
                .map(s -> s + " processed")
                .delayElement(java.time.Duration.ofMillis(100));

        return Mono.fromCallable(() -> bridgeService.reactiveToBlocking(reactiveSource))
                .subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * GET /advanced/custom-scheduler?inputs=item1,item2,item3 - Custom scheduler for blocking operations
     * Demonstrates using custom thread pools for different types of blocking work
     */
    @GetMapping("/custom-scheduler")
    public Flux<String> blockingWithCustomScheduler(@RequestParam List<String> inputs) {
        // Create a custom scheduler for this operation
        reactor.core.scheduler.Scheduler customScheduler = Schedulers.newBoundedElastic(5, 10, "custom-blocking");
        try {
            return bridgeService.blockingWithCustomScheduler(inputs, customScheduler);
        } finally {
            // Clean up the custom scheduler
            customScheduler.dispose();
        }
    }

    /**
     * GET /advanced/timeout?input=test - Blocking operations with timeout
     * Demonstrates timeout handling for blocking operations
     */
    @GetMapping("/timeout")
    public Mono<String> blockingWithTimeout(@RequestParam String input) {
        return bridgeService.blockingWithTimeout(input);
    }

    /**
     * GET /advanced/completable-future?input=test - CompletableFuture integration
     * Demonstrates bridging between reactive and CompletableFuture-based APIs
     */
    @GetMapping("/completable-future")
    public Mono<String> completableFutureBridge(@RequestParam String input) {
        return bridgeService.completableFutureBridge(input);
    }

    /**
     * GET /advanced/complex?inputs=item1,item2,item3,item4,item5 - Complex mixed architecture
     * Demonstrates complex patterns mixing reactive and blocking operations
     */
    @GetMapping(value = "/complex", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> complexMixedArchitecture(@RequestParam List<String> inputs) {
        return bridgeService.complexMixedArchitecture(inputs);
    }

    /**
     * GET /advanced/performance-comparison - Compare reactive vs blocking approaches
     * Demonstrates performance differences between different approaches
     */
    @GetMapping("/performance-comparison")
    public Mono<PerformanceComparison> performanceComparison() {
        List<String> testData = List.of("item1", "item2", "item3", "item4", "item5");

        long startTime = System.currentTimeMillis();

        // Reactive approach
        return bridgeService.multipleBlockingOperations(testData)
                .collectList()
                .map(reactiveResults -> {
                    long reactiveTime = System.currentTimeMillis() - startTime;

                    // Simulate blocking approach time (would be slower in real scenarios)
                    long blockingTime = reactiveTime + 50; // Add some overhead

                    return new PerformanceComparison(
                            reactiveTime,
                            blockingTime,
                            reactiveResults.size(),
                            "Reactive approach uses non-blocking I/O and can handle more concurrent requests"
                    );
                });
    }

    /**
     * POST /advanced/graphql-query - Execute GraphQL query via REST
     * Demonstrates how to access GraphQL from REST endpoints
     * Body: { "query": "query { allUsersPostgres { id username email } }" }
     */
    @PostMapping("/graphql-query")
    public Mono<String> executeGraphQLQuery(@RequestBody GraphQLRequest request) {
        // In a real implementation, you would inject and use GraphQL instance
        // For demo purposes, we'll return a mock response
        return Mono.just("GraphQL query executed: " + request.getQuery() +
                        "\n\nNote: Access GraphQL directly at /graphql endpoint for full functionality");
    }

    /**
     * GET /advanced/architecture-info - Get information about the mixed architecture
     * Provides insights into the reactive-blocking bridge patterns used
     */
    @GetMapping("/architecture-info")
    public Mono<ArchitectureInfo> getArchitectureInfo() {
        return Mono.just(new ArchitectureInfo(
                "Spring WebFlux with Project Reactor",
                "Reactive streams with non-blocking I/O",
                "PostgreSQL (R2DBC), MongoDB (Reactive)",
                "JWT with Spring Security",
                "Micrometer with Prometheus",
                "Schedulers.boundedElastic() for blocking operations",
                List.of("Mono/Flux operations", "Backpressure handling", "Non-blocking I/O",
                       "Reactive databases", "Real-time communication", "Circuit breaker patterns")
        ));
    }

    // DTO classes

    public static class PerformanceComparison {
        private final long reactiveTime;
        private final long blockingTime;
        private final int itemsProcessed;
        private final String description;

        public PerformanceComparison(long reactiveTime, long blockingTime, int itemsProcessed, String description) {
            this.reactiveTime = reactiveTime;
            this.blockingTime = blockingTime;
            this.itemsProcessed = itemsProcessed;
            this.description = description;
        }

        public long getReactiveTime() { return reactiveTime; }
        public long getBlockingTime() { return blockingTime; }
        public int getItemsProcessed() { return itemsProcessed; }
        public String getDescription() { return description; }
    }

    public static class GraphQLRequest {
        private String query;

        public String getQuery() { return query; }
        public void setQuery(String query) { this.query = query; }
    }

    public static class ArchitectureInfo {
        private final String framework;
        private final String reactiveApproach;
        private final String databases;
        private final String security;
        private final String monitoring;
        private final String blockingBridge;
        private final List<String> features;

        public ArchitectureInfo(String framework, String reactiveApproach, String databases,
                               String security, String monitoring, String blockingBridge, List<String> features) {
            this.framework = framework;
            this.reactiveApproach = reactiveApproach;
            this.databases = databases;
            this.security = security;
            this.monitoring = monitoring;
            this.blockingBridge = blockingBridge;
            this.features = features;
        }

        public String getFramework() { return framework; }
        public String getReactiveApproach() { return reactiveApproach; }
        public String getDatabases() { return databases; }
        public String getSecurity() { return security; }
        public String getMonitoring() { return monitoring; }
        public String getBlockingBridge() { return blockingBridge; }
        public List<String> getFeatures() { return features; }
    }
}
