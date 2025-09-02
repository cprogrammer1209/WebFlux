package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.service.ReactorErrorHandlingService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * REST Controller demonstrating Reactor error handling operators.
 *
 * This controller shows:
 * - onErrorReturn usage
 * - onErrorResume usage
 * - onErrorContinue usage
 * - onErrorMap usage
 * - retry patterns
 * - timeout handling
 * - Complex error scenarios
 */
@RestController
@RequestMapping("/error-handling")
@RequiredArgsConstructor
public class ReactorErrorHandlingController {

    private final ReactorErrorHandlingService errorHandlingService;

    /**
     * GET /error-handling/on-error-return?input=value
     * Demonstrates onErrorReturn - triggers error if input is "error"
     */
    @GetMapping("/on-error-return")
    public Mono<String> demonstrateOnErrorReturn(@RequestParam String input) {
        return errorHandlingService.demonstrateOnErrorReturn(input);
    }

    /**
     * GET /error-handling/on-error-resume?input=value
     * Demonstrates onErrorResume - triggers ResourceNotFoundException if input is "error"
     */
    @GetMapping("/on-error-resume")
    public Mono<String> demonstrateOnErrorResume(@RequestParam String input) {
        return errorHandlingService.demonstrateOnErrorResume(input);
    }

    /**
     * GET /error-handling/on-error-continue?inputs=value1,value2,error-value3,value4
     * Demonstrates onErrorContinue - processes list but continues on individual errors
     */
    @GetMapping("/on-error-continue")
    public Flux<String> demonstrateOnErrorContinue(@RequestParam List<String> inputs) {
        return errorHandlingService.demonstrateOnErrorContinue(inputs);
    }

    /**
     * GET /error-handling/on-error-map?input=value
     * Demonstrates onErrorMap - transforms IllegalArgumentException to BusinessException
     */
    @GetMapping("/on-error-map")
    public Mono<String> demonstrateOnErrorMap(@RequestParam String input) {
        return errorHandlingService.demonstrateOnErrorMap(input);
    }

    /**
     * GET /error-handling/retry?input=value
     * Demonstrates retry - randomly fails and retries up to 3 times
     */
    @GetMapping("/retry")
    public Mono<String> demonstrateRetry(@RequestParam String input) {
        return errorHandlingService.demonstrateRetry(input);
    }

    /**
     * GET /error-handling/timeout?input=value
     * Demonstrates timeout - use "slow" as input to trigger timeout
     */
    @GetMapping("/timeout")
    public Mono<String> demonstrateTimeout(@RequestParam String input) {
        return errorHandlingService.demonstrateTimeout(input);
    }

    /**
     * GET /error-handling/do-on-error?input=value
     * Demonstrates doOnError - triggers error if input is "error"
     */
    @GetMapping("/do-on-error")
    public Mono<String> demonstrateDoOnError(@RequestParam String input) {
        return errorHandlingService.demonstrateDoOnError(input);
    }

    /**
     * GET /error-handling/complex?inputs=value1,notfound-value2,external-value3,business-value4,timeout-value5
     * Demonstrates complex error handling combining multiple operators
     */
    @GetMapping("/complex")
    public Flux<String> demonstrateComplexErrorHandling(@RequestParam List<String> inputs) {
        return errorHandlingService.demonstrateComplexErrorHandling(inputs);
    }

    /**
     * GET /error-handling/nested?input=value
     * Demonstrates nested error handling - use "nested" to trigger nested error
     */
    @GetMapping("/nested")
    public Mono<String> demonstrateNestedErrorHandling(@RequestParam String input) {
        return errorHandlingService.demonstrateNestedErrorHandling(input);
    }

    /**
     * GET /error-handling/database?id=value
     * Demonstrates database error handling - use "db-error" or "not-found"
     */
    @GetMapping("/database")
    public Mono<String> demonstrateDatabaseErrorHandling(@RequestParam String id) {
        return errorHandlingService.demonstrateDatabaseErrorHandling(id);
    }

    /**
     * GET /error-handling/circuit-breaker?input=value
     * Demonstrates circuit breaker pattern with random failures
     */
    @GetMapping("/circuit-breaker")
    public Mono<String> demonstrateCircuitBreaker(@RequestParam String input) {
        return errorHandlingService.demonstrateCircuitBreaker(input);
    }

    /**
     * GET /error-handling/test-all
     * Runs all error handling demonstrations in sequence
     */
    @GetMapping("/test-all")
    public Flux<String> testAllErrorHandling() {
        return Flux.concat(
                Flux.just("=== Testing onErrorReturn ==="),
                errorHandlingService.demonstrateOnErrorReturn("error"),

                Flux.just("=== Testing onErrorResume ==="),
                errorHandlingService.demonstrateOnErrorResume("error"),

                Flux.just("=== Testing onErrorContinue ==="),
                errorHandlingService.demonstrateOnErrorContinue(List.of("good1", "error-item", "good2")),

                Flux.just("=== Testing onErrorMap ==="),
                errorHandlingService.demonstrateOnErrorMap("error"),

                Flux.just("=== Testing retry ==="),
                errorHandlingService.demonstrateRetry("test"),

                Flux.just("=== Testing timeout ==="),
                errorHandlingService.demonstrateTimeout("slow"),

                Flux.just("=== Testing doOnError ==="),
                errorHandlingService.demonstrateDoOnError("error"),

                Flux.just("=== Testing nested error handling ==="),
                errorHandlingService.demonstrateNestedErrorHandling("nested"),

                Flux.just("=== Testing database error handling ==="),
                errorHandlingService.demonstrateDatabaseErrorHandling("db-error"),

                Flux.just("=== Testing circuit breaker ==="),
                errorHandlingService.demonstrateCircuitBreaker("test"),

                Flux.just("=== All error handling tests completed ===")
        );
    }
}
