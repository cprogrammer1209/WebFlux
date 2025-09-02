package com.example.reactivewebfluxdemo.service;

import com.example.reactivewebfluxdemo.exception.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

/**
 * Service demonstrating Reactor error handling operators.
 *
 * This service shows:
 * - onErrorReturn: Return default value on error
 * - onErrorResume: Resume with alternative publisher
 * - onErrorContinue: Continue processing despite errors
 * - onErrorMap: Transform errors
 * - retry: Retry failed operations
 * - timeout: Handle timeouts
 * - doOnError: Side effects on error
 */
@Slf4j
@Service
public class ReactorErrorHandlingService {

    /**
     * Demonstrates onErrorReturn - returns default value on error.
     * Useful for providing fallback values when operations fail.
     */
    public Mono<String> demonstrateOnErrorReturn(String input) {
        return Mono.fromCallable(() -> {
                    if ("error".equals(input)) {
                        throw new IllegalArgumentException("Invalid input: " + input);
                    }
                    return "Processed: " + input;
                })
                .onErrorReturn("Default fallback value")
                .doOnNext(result -> log.info("onErrorReturn result: {}", result));
    }

    /**
     * Demonstrates onErrorResume - resumes with alternative publisher.
     * Useful for fallback strategies and alternative data sources.
     */
    public Mono<String> demonstrateOnErrorResume(String input) {
        return Mono.fromCallable(() -> {
                    if ("error".equals(input)) {
                        throw new ResourceNotFoundException("Resource not found: " + input);
                    }
                    return "Processed: " + input;
                })
                .onErrorResume(ResourceNotFoundException.class, ex -> {
                    log.warn("Resource not found, providing alternative: {}", ex.getMessage());
                    return Mono.just("Alternative resource data");
                })
                .onErrorResume(Exception.class, ex -> {
                    log.error("Unexpected error, providing generic fallback: {}", ex.getMessage());
                    return Mono.just("Generic fallback data");
                })
                .doOnNext(result -> log.info("onErrorResume result: {}", result));
    }

    /**
     * Demonstrates onErrorContinue - continues processing despite individual errors.
     * Useful for processing collections where some items might fail.
     */
    public Flux<String> demonstrateOnErrorContinue(List<String> inputs) {
        return Flux.fromIterable(inputs)
                .map(input -> {
                    if (input.contains("error")) {
                        throw new IllegalArgumentException("Invalid input: " + input);
                    }
                    return "Processed: " + input;
                })
                .onErrorContinue((error, item) -> {
                    log.warn("Error processing item '{}', continuing: {}", item, error.getMessage());
                })
                .doOnNext(result -> log.info("onErrorContinue result: {}", result));
    }

    /**
     * Demonstrates onErrorMap - transforms errors to different types.
     * Useful for error type conversion and custom error handling.
     */
    public Mono<String> demonstrateOnErrorMap(String input) {
        return Mono.fromCallable(() -> {
                    if ("error".equals(input)) {
                        throw new IllegalArgumentException("Original error: " + input);
                    }
                    return "Processed: " + input;
                })
                .onErrorMap(IllegalArgumentException.class, ex ->
                        new BusinessException("Business logic error: " + ex.getMessage()))
                .onErrorMap(BusinessException.class, ex ->
                        new ValidationException("Validation failed: " + ex.getMessage()))
                .doOnNext(result -> log.info("onErrorMap result: {}", result));
    }

    /**
     * Demonstrates retry operators - retries failed operations.
     * Useful for transient failures and network issues.
     */
    public Mono<String> demonstrateRetry(String input) {
        return Mono.fromCallable(() -> {
                    // Simulate occasional failure
                    if (Math.random() > 0.7) {
                        throw new ExternalServiceException("Service temporarily unavailable", "external-service");
                    }
                    return "Processed after possible retry: " + input;
                })
                .retry(3) // Retry up to 3 times
                .doOnNext(result -> log.info("Retry successful result: {}", result))
                .onErrorResume(ExternalServiceException.class, ex -> {
                    log.error("All retries failed: {}", ex.getMessage());
                    return Mono.just("Fallback after retries exhausted");
                });
    }

    /**
     * Demonstrates timeout handling.
     * Useful for preventing hanging operations.
     */
    public Mono<String> demonstrateTimeout(String input) {
        return Mono.fromCallable(() -> {
                    // Simulate slow operation
                    if ("slow".equals(input)) {
                        Thread.sleep(3000); // 3 seconds
                    }
                    return "Processed: " + input;
                })
                .timeout(Duration.ofSeconds(2))
                .onErrorResume(java.util.concurrent.TimeoutException.class, ex -> {
                    log.warn("Operation timed out: {}", ex.getMessage());
                    return Mono.just("Timeout fallback result");
                })
                .doOnNext(result -> log.info("Timeout demo result: {}", result));
    }

    /**
     * Demonstrates doOnError - side effects on error.
     * Useful for logging, metrics, and cleanup without affecting the stream.
     */
    public Mono<String> demonstrateDoOnError(String input) {
        return Mono.fromCallable(() -> {
                    if ("error".equals(input)) {
                        throw new RuntimeException("Simulated error");
                    }
                    return "Processed: " + input;
                })
                .doOnError(error -> log.error("Error occurred (doOnError): {}", error.getMessage()))
                .doOnError(error -> {
                    // Could send metrics, alerts, etc.
                    System.out.println("Sending error alert: " + error.getMessage());
                })
                .onErrorReturn("Fallback after doOnError")
                .doOnNext(result -> log.info("doOnError demo result: {}", result));
    }

    /**
     * Complex example combining multiple error handling operators.
     * Demonstrates real-world error handling patterns.
     */
    public Flux<String> demonstrateComplexErrorHandling(List<String> inputs) {
        return Flux.fromIterable(inputs)
                .flatMap(input -> Mono.fromCallable(() -> {
                            // Simulate different types of errors
                            if (input.contains("notfound")) {
                                throw new ResourceNotFoundException("Resource not found: " + input);
                            } else if (input.contains("external")) {
                                throw new ExternalServiceException("External service failed", "test-service");
                            } else if (input.contains("business")) {
                                throw new BusinessException("Business rule violation: " + input);
                            } else if (input.contains("timeout")) {
                                Thread.sleep(100); // Simulate slow operation
                                throw new RuntimeException("Timeout simulation");
                            }
                            return "Successfully processed: " + input;
                        })
                        .timeout(Duration.ofMillis(50))
                        .retry(2)
                        .onErrorResume(ResourceNotFoundException.class, ex ->
                                Mono.just("Handled not found: " + input))
                        .onErrorResume(ExternalServiceException.class, ex ->
                                Mono.just("Handled external error: " + input))
                        .onErrorResume(BusinessException.class, ex ->
                                Mono.just("Handled business error: " + input))
                        .onErrorResume(java.util.concurrent.TimeoutException.class, ex ->
                                Mono.just("Handled timeout: " + input))
                        .onErrorReturn("Generic fallback: " + input))
                .doOnNext(result -> log.info("Complex error handling result: {}", result));
    }

    /**
     * Demonstrates error handling in nested reactive operations.
     */
    public Mono<String> demonstrateNestedErrorHandling(String input) {
        return Mono.fromCallable(() -> "Outer: " + input)
                .flatMap(outerResult -> {
                    // Nested operation that might fail
                    return Mono.fromCallable(() -> {
                                if (input.contains("nested")) {
                                    throw new IllegalStateException("Nested operation failed");
                                }
                                return "Inner: " + outerResult;
                            })
                            .onErrorResume(IllegalStateException.class, ex ->
                                    Mono.just("Nested fallback: " + outerResult))
                            .map(innerResult -> outerResult + " -> " + innerResult);
                })
                .onErrorResume(Exception.class, ex ->
                        Mono.just("Outer fallback: " + input))
                .doOnNext(result -> log.info("Nested error handling result: {}", result));
    }

    /**
     * Demonstrates error handling with database-like operations.
     */
    public Mono<String> demonstrateDatabaseErrorHandling(String id) {
        return Mono.fromCallable(() -> {
                    // Simulate database operation
                    if ("db-error".equals(id)) {
                        throw new DatabaseException("Database connection failed", "SELECT");
                    } else if ("not-found".equals(id)) {
                        throw new ResourceNotFoundException("User", id);
                    }
                    return "User data for: " + id;
                })
                .onErrorMap(DatabaseException.class, ex ->
                        new BusinessException("Database temporarily unavailable"))
                .retryWhen(reactor.util.retry.Retry.backoff(2, Duration.ofSeconds(1))
                        .filter(DatabaseException.class::isInstance))
                .onErrorResume(ResourceNotFoundException.class, ex ->
                        Mono.just("User not found, returning default data"))
                .doOnNext(result -> log.info("Database error handling result: {}", result));
    }

    /**
     * Demonstrates circuit breaker pattern with error handling.
     */
    public Mono<String> demonstrateCircuitBreaker(String input) {
        return Mono.fromCallable(() -> {
                    // Simulate service that might be down
                    if (Math.random() > 0.8) {
                        throw new ExternalServiceException("Service circuit open", "circuit-breaker-service");
                    }
                    return "Circuit breaker success: " + input;
                })
                .timeout(Duration.ofSeconds(1))
                .retry(1)
                .onErrorResume(ExternalServiceException.class, ex -> {
                    log.warn("Circuit breaker triggered: {}", ex.getMessage());
                    return Mono.just("Circuit breaker fallback: " + input);
                })
                .onErrorResume(java.util.concurrent.TimeoutException.class, ex -> {
                    log.warn("Timeout in circuit breaker: {}", ex.getMessage());
                    return Mono.just("Circuit breaker timeout fallback: " + input);
                })
                .doOnNext(result -> log.info("Circuit breaker result: {}", result));
    }
}
