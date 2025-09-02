package com.example.reactivewebfluxdemo.reactor;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Service demonstrating core Project Reactor concepts with Mono and Flux.
 *
 * This class showcases:
 * - Basic Mono and Flux creation and operations
 * - Transformation operators (map, flatMap)
 * - Filtering operators (filter)
 * - Combination operators (zip, merge)
 * - Error handling strategies
 * - Scheduler usage for thread management
 */
@Slf4j
@Service
public class ReactorDemoService {

    /**
     * Demonstrates Mono creation and basic transformation operators.
     * Mono represents 0 or 1 element in a reactive stream.
     */
    public Mono<String> demonstrateMonoOperations() {
        return Mono.just("Hello Reactive World")
                .map(String::toUpperCase)  // Transform the data
                .map(s -> s + " - Processed by Mono")
                .doOnNext(result -> log.info("Mono processed: {}", result))
                .doOnError(error -> log.error("Mono error: {}", error.getMessage()));
    }

    /**
     * Demonstrates Flux creation and streaming operations.
     * Flux represents 0 to N elements in a reactive stream.
     */
    public Flux<String> demonstrateFluxOperations() {
        return Flux.fromIterable(List.of("Apple", "Banana", "Cherry", "Date", "Elderberry"))
                .map(String::toLowerCase)  // Transform each element
                .filter(fruit -> fruit.length() > 5)  // Filter elements
                .map(fruit -> fruit + " (filtered)")
                .doOnNext(fruit -> log.info("Processing fruit: {}", fruit));
    }

    /**
     * Demonstrates flatMap for asynchronous operations.
     * flatMap allows each element to be transformed into a Publisher (Mono/Flux)
     * and then flattens the results into a single stream.
     */
    public Flux<String> demonstrateFlatMap() {
        return Flux.fromIterable(List.of("user1", "user2", "user3"))
                .flatMap(this::fetchUserDetailsAsync)  // Each user becomes a Mono<String>
                .doOnNext(detail -> log.info("User detail: {}", detail));
    }

    /**
     * Simulates an asynchronous user detail fetch operation.
     */
    private Mono<String> fetchUserDetailsAsync(String userId) {
        return Mono.fromCallable(() -> {
            // Simulate async operation (database call, HTTP request, etc.)
            Thread.sleep(100); // Simulate delay
            return "Details for " + userId + " - Name: " + userId.toUpperCase() + ", Age: " + (20 + userId.length());
        })
        .subscribeOn(Schedulers.boundedElastic()) // Run on separate thread pool
        .doOnNext(result -> log.info("Fetched details for {}: {}", userId, result));
    }

    /**
     * Demonstrates zip operator to combine multiple publishers.
     * zip waits for all publishers to emit an element, then combines them.
     */
    public Flux<String> demonstrateZip() {
        Flux<String> names = Flux.just("Alice", "Bob", "Charlie");
        Flux<Integer> ages = Flux.just(25, 30, 35);
        Flux<String> cities = Flux.just("New York", "London", "Tokyo");

        return Flux.zip(names, ages, cities)
                .map(tuple -> String.format("Name: %s, Age: %d, City: %s",
                        tuple.getT1(), tuple.getT2(), tuple.getT3()))
                .doOnNext(person -> log.info("Combined person: {}", person));
    }

    /**
     * Demonstrates merge operator to combine multiple publishers.
     * merge doesn't wait - it emits elements as they become available.
     */
    public Flux<String> demonstrateMerge() {
        Flux<String> flux1 = Flux.just("A1", "A2", "A3").delayElements(Duration.ofMillis(100));
        Flux<String> flux2 = Flux.just("B1", "B2", "B3").delayElements(Duration.ofMillis(150));

        return Flux.merge(flux1, flux2)
                .doOnNext(item -> log.info("Merged item: {}", item));
    }

    /**
     * Demonstrates error handling with onErrorResume.
     * onErrorResume provides a fallback publisher when an error occurs.
     */
    public Mono<String> demonstrateErrorHandlingResume() {
        return Mono.fromCallable(() -> {
            if (Math.random() > 0.7) {
                throw new RuntimeException("Random error occurred!");
            }
            return "Success: Data processed";
        })
        .onErrorResume(error -> {
            log.warn("Error occurred, providing fallback: {}", error.getMessage());
            return Mono.just("Fallback: Default data");
        })
        .doOnNext(result -> log.info("Final result: {}", result));
    }

    /**
     * Demonstrates error handling with onErrorReturn.
     * onErrorReturn returns a specific value when an error occurs.
     */
    public Mono<String> demonstrateErrorHandlingReturn() {
        return Mono.fromCallable(() -> {
            if (Math.random() > 0.5) {
                throw new RuntimeException("Processing failed!");
            }
            return "Data processed successfully";
        })
        .onErrorReturn("Error: Default value returned")
        .doOnNext(result -> log.info("Result with error handling: {}", result));
    }

    /**
     * Demonstrates Schedulers for thread management.
     * Different schedulers for different types of work:
     * - parallel(): CPU-intensive tasks
     * - boundedElastic(): I/O operations, blocking calls
     * - single(): Sequential operations
     */
    public Flux<String> demonstrateSchedulers() {
        return Flux.fromIterable(List.of("task1", "task2", "task3", "task4"))
                // CPU-intensive work on parallel scheduler
                .publishOn(Schedulers.parallel())
                .map(this::simulateCpuIntensiveWork)

                // I/O operations on boundedElastic scheduler
                .publishOn(Schedulers.boundedElastic())
                .flatMap(this::simulateIoOperation)

                // Final processing
                .doOnNext(result -> log.info("Scheduler demo result: {}", result));
    }

    /**
     * Simulates CPU-intensive work (should run on parallel scheduler)
     */
    private String simulateCpuIntensiveWork(String task) {
        log.info("CPU work for {} on thread: {}", task, Thread.currentThread().getName());
        // Simulate CPU computation
        for (int i = 0; i < 100000; i++) {
            Math.sqrt(i);
        }
        return task + " - CPU processed";
    }

    /**
     * Simulates I/O operation (should run on boundedElastic scheduler)
     */
    private Mono<String> simulateIoOperation(String task) {
        return Mono.fromCallable(() -> {
            log.info("I/O work for {} on thread: {}", task, Thread.currentThread().getName());
            Thread.sleep(50); // Simulate I/O delay
            return task + " - I/O completed";
        });
    }

    /**
     * Demonstrates bridging blocking code with reactive streams.
     * Uses Schedulers.boundedElastic() to run blocking operations without blocking the main thread.
     */
    public Mono<String> demonstrateBlockingBridge() {
        return Mono.fromCallable(() -> {
            log.info("Starting blocking operation on thread: {}", Thread.currentThread().getName());

            // Simulate blocking call (JDBC, file I/O, etc.)
            Thread.sleep(200);

            log.info("Blocking operation completed on thread: {}", Thread.currentThread().getName());
            return "Blocking operation result";
        })
        .subscribeOn(Schedulers.boundedElastic()) // Run blocking code on elastic scheduler
        .doOnNext(result -> log.info("Blocking bridge result: {}", result));
    }

    /**
     * Demonstrates converting CompletableFuture to Mono.
     * Useful when integrating with existing async APIs.
     */
    public Mono<String> demonstrateCompletableFutureBridge() {
        CompletableFuture<String> future = CompletableFuture.supplyAsync(() -> {
            try {
                Thread.sleep(100);
                return "Async operation result";
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });

        return Mono.fromFuture(future)
                .doOnNext(result -> log.info("Future bridge result: {}", result));
    }

    /**
     * Complex example combining multiple operators and error handling.
     */
    public Flux<String> demonstrateComplexPipeline() {
        return Flux.range(1, 10)
                .map(i -> {
                    if (i == 7) {
                        throw new RuntimeException("Error at number 7");
                    }
                    return "Number: " + i;
                })
                .onErrorContinue((error, item) -> {
                    log.warn("Error processing item {}, continuing: {}", item, error.getMessage());
                })
                .filter(s -> !s.contains("3")) // Filter out numbers containing '3'
                .flatMap(this::enrichData) // Async enrichment
                .take(5) // Limit to first 5 results
                .doOnNext(result -> log.info("Complex pipeline result: {}", result));
    }

    /**
     * Helper method for data enrichment in complex pipeline
     */
    private Mono<String> enrichData(String input) {
        return Mono.just(input + " - Enriched")
                .delayElement(Duration.ofMillis(10));
    }
}
