package com.example.reactivewebfluxdemo.reactor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/**
 * Unit tests for ReactorDemoService using StepVerifier.
 *
 * This test class demonstrates:
 * - StepVerifier usage for testing reactive streams
 * - Testing Mono and Flux operations
 * - Error testing in reactive streams
 * - Scheduler testing
 * - Complex pipeline testing
 */
@ExtendWith(MockitoExtension.class)
class ReactorDemoServiceTest {

    @InjectMocks
    private ReactorDemoService reactorDemoService;

    @Test
    void testDemonstrateMonoOperations() {
        // Test Mono operations
        Mono<String> result = reactorDemoService.demonstrateMonoOperations();

        StepVerifier.create(result)
                .expectNext("Hello Reactive World - Processed by Mono")
                .verifyComplete();
    }

    @Test
    void testDemonstrateFluxOperations() {
        // Test Flux operations with filtering
        Flux<String> result = reactorDemoService.demonstrateFluxOperations();

        StepVerifier.create(result)
                .expectNext("apple (filtered)")
                .expectNext("cherry (filtered)")
                .expectNext("elderberry (filtered)")
                .verifyComplete();
    }

    @Test
    void testDemonstrateZip() {
        // Test zip operation combining multiple streams
        Flux<String> result = reactorDemoService.demonstrateZip();

        StepVerifier.create(result)
                .expectNext("Name: Alice, Age: 25, City: New York")
                .expectNext("Name: Bob, Age: 30, City: London")
                .expectNext("Name: Charlie, Age: 35, City: Tokyo")
                .verifyComplete();
    }

    @Test
    void testDemonstrateMerge() {
        // Test merge operation
        Flux<String> result = reactorDemoService.demonstrateMerge();

        StepVerifier.create(result)
                .expectNextCount(6) // 3 from flux1 + 3 from flux2
                .verifyComplete();
    }

    @Test
    void testDemonstrateErrorHandlingResume() {
        // Test onErrorResume - should return fallback value
        Mono<String> result = reactorDemoService.demonstrateErrorHandlingResume();

        StepVerifier.create(result)
                .expectNext("Success: Data processed")
                .verifyComplete();
    }

    @Test
    void testDemonstrateErrorHandlingReturn() {
        // Test onErrorReturn - should return fallback value
        Mono<String> result = reactorDemoService.demonstrateErrorHandlingReturn();

        StepVerifier.create(result)
                .expectNext("Data processed successfully")
                .verifyComplete();
    }

    @Test
    void testDemonstrateComplexPipeline() {
        // Test complex pipeline with error handling
        Flux<String> result = reactorDemoService.demonstrateComplexPipeline();

        StepVerifier.create(result)
                .expectNextCount(4) // Should process numbers 1-10 except 3 and 7 (error)
                .verifyComplete();
    }

    @Test
    void testDemonstrateCompletableFutureBridge() {
        // Test CompletableFuture to Mono conversion
        Mono<String> result = reactorDemoService.demonstrateCompletableFutureBridge();

        StepVerifier.create(result)
                .expectNext("Async operation result")
                .verifyComplete();
    }

    @Test
    void testFlatMapAsyncOperations() {
        // Test flatMap with async operations
        Flux<String> result = reactorDemoService.demonstrateFlatMap();

        StepVerifier.create(result)
                .expectNext("Details for user1 - Name: USER1, Age: 6")
                .expectNext("Details for user2 - Name: USER2, Age: 7")
                .expectNext("Details for user3 - Name: USER3, Age: 8")
                .verifyComplete();
    }

    @Test
    void testSchedulersDemonstration() {
        // Test scheduler usage (this is more about verifying the pipeline works)
        Flux<String> result = reactorDemoService.demonstrateSchedulers();

        StepVerifier.create(result)
                .expectNextCount(4)
                .verifyComplete();
    }

    @Test
    void testBlockingBridge() {
        // Test blocking to reactive bridge
        Mono<String> result = reactorDemoService.demonstrateBlockingBridge();

        StepVerifier.create(result)
                .expectNext("Blocking operation result")
                .verifyComplete();
    }

    @Test
    void testErrorScenarios() {
        // Test error scenario with onErrorResume
        StepVerifier.create(reactorDemoService.demonstrateErrorHandlingResume())
                .expectNextMatches(s -> s.contains("Success") || s.contains("Fallback"))
                .verifyComplete();
    }

    @Test
    void testTimeoutHandling() {
        // This test verifies that timeout handling works (implementation uses delay)
        Mono<String> result = reactorDemoService.demonstrateTimeout("slow");

        StepVerifier.create(result)
                .expectNext("Timeout fallback result")
                .verifyComplete();
    }

    @Test
    void testNestedErrorHandling() {
        // Test nested reactive operations
        Mono<String> result = reactorDemoService.demonstrateNestedErrorHandling("test");

        StepVerifier.create(result)
                .expectNext("Outer: test -> Inner: test")
                .verifyComplete();
    }

    @Test
    void testNestedErrorHandlingWithError() {
        // Test nested error handling
        Mono<String> result = reactorDemoService.demonstrateNestedErrorHandling("nested");

        StepVerifier.create(result)
                .expectNext("Outer: nested -> Nested fallback: nested")
                .verifyComplete();
    }

    @Test
    void testDoOnErrorHandling() {
        // Test doOnError side effects
        Mono<String> result = reactorDemoService.demonstrateDoOnError("error");

        StepVerifier.create(result)
                .expectNext("Fallback after doOnError")
                .verifyComplete();
    }

    @Test
    void testComplexErrorHandlingMultipleScenarios() {
        // Test complex error handling with various error types
        Flux<String> result = reactorDemoService.demonstrateComplexErrorHandling(
                java.util.List.of("good1", "notfound-error", "external-error", "business-error", "good2"));

        StepVerifier.create(result)
                .expectNext("Successfully processed: good1")
                .expectNext("Handled not found: notfound-error")
                .expectNext("Handled external error: external-error")
                .expectNext("Handled business error: business-error")
                .expectNext("Successfully processed: good2")
                .verifyComplete();
    }
}
