package com.example.reactivewebfluxdemo.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Service demonstrating blocking-reactive bridging patterns.
 *
 * This service shows:
 * - Converting blocking calls to reactive with Schedulers.boundedElastic()
 * - Mixing blocking and reactive APIs
 * - Handling legacy blocking code in reactive applications
 * - Proper thread pool management for blocking operations
 */
@Slf4j
@Service
public class BlockingReactiveBridgeService {

    /**
     * Demonstrates basic blocking to reactive conversion.
     * Uses Schedulers.boundedElastic() for blocking operations.
     */
    public Mono<String> blockingToReactiveBasic(String input) {
        return Mono.fromCallable(() -> {
                    log.info("Executing blocking operation on thread: {}", Thread.currentThread().getName());

                    // Simulate blocking I/O operation (database call, file I/O, etc.)
                    Thread.sleep(500);

                    log.info("Blocking operation completed on thread: {}", Thread.currentThread().getName());
                    return "Processed (blocking): " + input.toUpperCase();
                })
                .subscribeOn(Schedulers.boundedElastic()) // Run blocking code on elastic scheduler
                .doOnNext(result -> log.info("Reactive result: {}", result));
    }

    /**
     * Demonstrates multiple blocking operations in parallel.
     * Shows how to handle multiple blocking calls efficiently.
     */
    public Flux<String> multipleBlockingOperations(List<String> inputs) {
        return Flux.fromIterable(inputs)
                .flatMap(input -> Mono.fromCallable(() -> {
                            log.info("Processing {} on thread: {}", input, Thread.currentThread().getName());

                            // Simulate different processing times
                            Thread.sleep(200 + (int)(Math.random() * 300));

                            return "Result: " + input.toUpperCase();
                        })
                        .subscribeOn(Schedulers.boundedElastic()))
                .doOnNext(result -> log.info("Parallel processing result: {}", result));
    }

    /**
     * Demonstrates mixing reactive and blocking APIs.
     * Shows how to integrate reactive streams with blocking operations.
     */
    public Mono<String> mixedReactiveBlocking(String input) {
        // Start with reactive operation
        return Mono.just(input)
                .map(String::toLowerCase)
                .flatMap(processedInput -> {
                    // Switch to blocking operation
                    return Mono.fromCallable(() -> {
                                log.info("Switching to blocking for: {}", processedInput);

                                // Simulate blocking call
                                Thread.sleep(300);

                                return "Mixed result: " + processedInput;
                            })
                            .subscribeOn(Schedulers.boundedElastic());
                })
                .map(finalResult -> finalResult + " (completed)")
                .doOnNext(result -> log.info("Mixed operation completed: {}", result));
    }

    /**
     * Demonstrates handling legacy blocking APIs.
     * Simulates integration with existing blocking libraries.
     */
    public Flux<String> legacyBlockingIntegration(List<String> data) {
        return Flux.fromIterable(data)
                .buffer(3) // Process in batches of 3
                .flatMap(batch -> Mono.fromCallable(() -> {
                            log.info("Processing batch of {} items on thread: {}",
                                    batch.size(), Thread.currentThread().getName());

                            // Simulate legacy blocking API call
                            String result = legacyBlockingApi(batch);
                            Thread.sleep(400);

                            return "Batch processed: " + result;
                        })
                        .subscribeOn(Schedulers.boundedElastic()))
                .doOnNext(result -> log.info("Legacy integration result: {}", result));
    }

    /**
     * Demonstrates error handling in blocking-reactive bridges.
     * Shows how errors in blocking code are handled in reactive streams.
     */
    public Mono<String> blockingWithErrorHandling(String input) {
        return Mono.fromCallable(() -> {
                    log.info("Starting potentially failing blocking operation");

                    if ("error".equals(input)) {
                        throw new RuntimeException("Simulated blocking operation failure");
                    }

                    Thread.sleep(200);
                    return "Success: " + input;
                })
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(error -> {
                    log.warn("Blocking operation failed: {}", error.getMessage());
                    return Mono.just("Fallback result due to blocking error");
                })
                .doOnNext(result -> log.info("Error handling result: {}", result));
    }

    /**
     * Demonstrates reactive to blocking conversion (when needed).
     * Shows how to convert reactive results to blocking calls for legacy code.
     */
    public String reactiveToBlocking(Mono<String> reactiveSource) {
        try {
            log.info("Converting reactive to blocking on thread: {}", Thread.currentThread().getName());

            // Convert reactive to blocking (use with caution!)
            String result = reactiveSource.block();

            log.info("Converted reactive to blocking result: {}", result);
            return result;
        } catch (Exception e) {
            log.error("Error in reactive to blocking conversion: {}", e.getMessage());
            return "Error in conversion";
        }
    }

    /**
     * Demonstrates proper thread pool sizing for blocking operations.
     * Shows how to configure schedulers for different types of blocking work.
     */
    public Flux<String> blockingWithCustomScheduler(List<String> inputs, Scheduler customScheduler) {
        return Flux.fromIterable(inputs)
                .flatMap(input -> Mono.fromCallable(() -> {
                            log.info("Processing {} on custom scheduler thread: {}", input, Thread.currentThread().getName());

                            // Simulate work that benefits from custom thread pool
                            Thread.sleep(150);

                            return "Custom scheduler result: " + input;
                        })
                        .subscribeOn(customScheduler))
                .doOnNext(result -> log.info("Custom scheduler completed: {}", result));
    }

    /**
     * Demonstrates blocking operations with timeouts.
     * Shows how to prevent hanging blocking operations.
     */
    public Mono<String> blockingWithTimeout(String input) {
        return Mono.fromCallable(() -> {
                    log.info("Starting blocking operation with timeout");

                    // Simulate operation that might take too long
                    Thread.sleep(1000); // 1 second

                    return "Completed within timeout: " + input;
                })
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(java.time.Duration.ofMillis(500)) // 500ms timeout
                .onErrorResume(java.util.concurrent.TimeoutException.class, ex -> {
                    log.warn("Blocking operation timed out: {}", ex.getMessage());
                    return Mono.just("Timeout fallback result");
                })
                .doOnNext(result -> log.info("Timeout handling result: {}", result));
    }

    /**
     * Demonstrates integrating with CompletableFuture.
     * Shows how to bridge between reactive and CompletableFuture-based APIs.
     */
    public Mono<String> completableFutureBridge(String input) {
        return Mono.fromFuture(() -> {
                    log.info("Starting CompletableFuture operation");

                    return CompletableFuture.supplyAsync(() -> {
                                try {
                                    Thread.sleep(250);
                                    return "CompletableFuture result: " + input;
                                } catch (InterruptedException e) {
                                    throw new RuntimeException(e);
                                }
                            })
                            .exceptionally(error -> {
                                log.error("CompletableFuture error: {}", error.getMessage());
                                return "CompletableFuture fallback";
                            });
                })
                .doOnNext(result -> log.info("CompletableFuture bridge result: {}", result));
    }

    /**
     * Demonstrates complex mixed architecture patterns.
     * Shows reactive pipeline with multiple blocking integration points.
     */
    public Flux<String> complexMixedArchitecture(List<String> inputs) {
        return Flux.fromIterable(inputs)
                .log("input-received")
                // Reactive processing
                .map(String::toLowerCase)
                .log("after-reactive-processing")
                // Blocking operation 1
                .flatMap(processed -> Mono.fromCallable(() -> {
                            Thread.sleep(100);
                            return processed + " (blocking1)";
                        }).subscribeOn(Schedulers.boundedElastic()))
                .log("after-blocking-1")
                // More reactive processing
                .map(s -> s + " -> reactive")
                .log("after-reactive-2")
                // Blocking operation 2
                .flatMap(processed -> Mono.fromCallable(() -> {
                            Thread.sleep(150);
                            return processed + " (blocking2)";
                        }).subscribeOn(Schedulers.boundedElastic()))
                .log("after-blocking-2")
                // Final reactive processing
                .map(s -> "COMPLEX: " + s.toUpperCase())
                .log("final-result")
                .doOnNext(result -> log.info("Complex mixed architecture result: {}", result));
    }

    // Helper methods

    /**
     * Simulates a legacy blocking API that takes a batch of data.
     */
    private String legacyBlockingApi(List<String> batch) throws InterruptedException {
        // Simulate legacy API processing
        StringBuilder result = new StringBuilder();
        for (String item : batch) {
            result.append(item.toUpperCase()).append(",");
            Thread.sleep(50); // Simulate processing time per item
        }
        return result.toString();
    }
}
