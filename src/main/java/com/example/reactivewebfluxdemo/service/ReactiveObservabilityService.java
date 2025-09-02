package com.example.reactivewebfluxdemo.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Service demonstrating reactive pipeline observability.
 *
 * This service shows:
 * - Logging reactive pipelines with log()
 * - Checkpointing for debugging
 * - Custom metrics collection
 * - Performance monitoring
 * - Thread usage tracking
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ReactiveObservabilityService {

    private final MeterRegistry meterRegistry;

    // Custom metrics
    private final Counter requestsCounter = Counter.builder("reactive.requests.total")
            .description("Total number of reactive requests")
            .register(meterRegistry);

    private final Counter errorsCounter = Counter.builder("reactive.errors.total")
            .description("Total number of reactive errors")
            .register(meterRegistry);

    private final Timer processingTimer = Timer.builder("reactive.processing.duration")
            .description("Time spent processing reactive operations")
            .register(meterRegistry);

    private final AtomicLong activeOperations = meterRegistry.gauge("reactive.operations.active",
            new AtomicLong(0));

    /**
     * Demonstrates logging in reactive pipelines.
     * The log() operator adds logging at each stage of the pipeline.
     */
    public Flux<String> demonstrateLogging() {
        return Flux.range(1, 5)
                .map(i -> "Item " + i)
                .log("after-map")  // Log after map operation
                .filter(s -> !s.contains("3"))
                .log("after-filter")  // Log after filter operation
                .map(String::toUpperCase)
                .log("after-uppercase")  // Log after uppercase operation
                .doOnNext(item -> log.info("Final processed item: {}", item));
    }

    /**
     * Demonstrates checkpointing for debugging reactive streams.
     * Checkpointing helps identify where errors occur in complex pipelines.
     */
    public Mono<String> demonstrateCheckpointing(String input) {
        return Mono.just(input)
                .checkpoint("input-validation")  // Checkpoint 1
                .map(this::validateInput)
                .checkpoint("after-validation")  // Checkpoint 2
                .flatMap(this::processAsync)
                .checkpoint("after-async-processing")  // Checkpoint 3
                .map(this::transformResult)
                .checkpoint("final-transformation")  // Checkpoint 4
                .doOnNext(result -> log.info("Checkpoint demo completed: {}", result));
    }

    /**
     * Demonstrates custom metrics collection in reactive streams.
     */
    public Flux<String> demonstrateMetrics(List<String> items) {
        return Flux.fromIterable(items)
                .doOnSubscribe(sub -> {
                    requestsCounter.increment();
                    activeOperations.incrementAndGet();
                    log.info("Started processing batch of {} items", items.size());
                })
                .map(this::processWithMetrics)
                .doOnNext(result -> log.info("Processed item with metrics: {}", result))
                .doOnError(error -> {
                    errorsCounter.increment();
                    log.error("Error in metrics demo: {}", error.getMessage());
                })
                .doFinally(signal -> {
                    activeOperations.decrementAndGet();
                    log.info("Completed processing batch");
                });
    }

    /**
     * Demonstrates performance monitoring with timers.
     */
    public Mono<String> demonstratePerformanceMonitoring(String input) {
        return Mono.fromCallable(() -> {
                    Timer.Sample sample = Timer.start(meterRegistry);
                    try {
                        // Simulate some processing time
                        Thread.sleep(100);
                        String result = "Processed: " + input.toUpperCase();

                        sample.stop(Timer.builder("reactive.performance.operation")
                                .description("Performance of reactive operation")
                                .register(meterRegistry));

                        return result;
                    } catch (Exception e) {
                        sample.stop(Timer.builder("reactive.performance.error")
                                .description("Performance of failed reactive operation")
                                .register(meterRegistry));
                        throw new RuntimeException(e);
                    }
                })
                .doOnNext(result -> log.info("Performance monitored operation completed: {}", result));
    }

    /**
     * Demonstrates thread usage tracking in reactive operations.
     * This is crucial for understanding thread utilization in reactive applications.
     */
    public Flux<String> demonstrateThreadTracking() {
        return Flux.range(1, 10)
                .doOnNext(i -> log.info("Processing {} on thread: {}", i, Thread.currentThread().getName()))
                .publishOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .doOnNext(i -> log.info("After publishOn {} on thread: {}", i, Thread.currentThread().getName()))
                .map(i -> "Processed " + i + " on " + Thread.currentThread().getName())
                .subscribeOn(reactor.core.scheduler.Schedulers.parallel())
                .doOnNext(result -> log.info("Final result: {}", result));
    }

    /**
     * Demonstrates comprehensive observability with all techniques combined.
     */
    public Flux<String> demonstrateComprehensiveObservability(List<String> inputs) {
        return Flux.fromIterable(inputs)
                .log("input-stream")
                .checkpoint("input-processing")
                .doOnSubscribe(sub -> {
                    requestsCounter.increment();
                    activeOperations.incrementAndGet();
                    log.info("Starting comprehensive observability demo");
                })
                .map(this::complexProcessing)
                .checkpoint("after-complex-processing")
                .onErrorContinue((error, item) -> {
                    errorsCounter.increment();
                    log.warn("Error processing item '{}': {}", item, error.getMessage());
                })
                .log("output-stream")
                .doOnNext(result -> log.info("Comprehensive demo result: {}", result))
                .doFinally(signal -> {
                    activeOperations.decrementAndGet();
                    log.info("Completed comprehensive observability demo");
                });
    }

    /**
     * Demonstrates reactive stream monitoring with custom gauges.
     */
    public Flux<String> demonstrateGauges() {
        AtomicLong processedItems = meterRegistry.gauge("reactive.items.processed",
                new AtomicLong(0));

        return Flux.interval(Duration.ofMillis(500))
                .take(10)
                .map(i -> {
                    processedItems.incrementAndGet();
                    return "Item " + (i + 1) + " processed";
                })
                .doOnNext(item -> log.info("Gauge demo: {}", item));
    }

    // Helper methods

    private String validateInput(String input) {
        if (input == null || input.trim().isEmpty()) {
            throw new IllegalArgumentException("Input cannot be null or empty");
        }
        return input.trim();
    }

    private Mono<String> processAsync(String input) {
        return Mono.fromCallable(() -> {
                    Thread.sleep(50); // Simulate async processing
                    return input + " (async processed)";
                })
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
    }

    private String transformResult(String input) {
        return "RESULT: " + input.toUpperCase();
    }

    private String processWithMetrics(String input) {
        // Simulate processing with some delay
        try {
            Thread.sleep(10);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return input.toUpperCase() + " (metrics)";
    }

    private String complexProcessing(String input) {
        // Simulate complex processing that might fail
        if ("error".equals(input)) {
            throw new RuntimeException("Simulated processing error");
        }
        return input.toUpperCase() + " (complex)";
    }
}
