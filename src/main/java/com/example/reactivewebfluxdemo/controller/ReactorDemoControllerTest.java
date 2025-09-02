package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.reactor.ReactorDemoService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

import static org.mockito.Mockito.when;

/**
 * Integration tests for ReactorDemoController using WebTestClient.
 *
 * This test class demonstrates:
 * - WebTestClient usage for testing reactive controllers
 * - Testing Mono and Flux endpoints
 * - Server-Sent Events testing
 * - Response verification
 * - Integration testing patterns
 */
@WebFluxTest(ReactorDemoController.class)
class ReactorDemoControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockBean
    private ReactorDemoService reactorDemoService;

    @Test
    void testGetMonoExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateMonoOperations())
                .thenReturn(Mono.just("Hello Reactive World - Processed by Mono"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/mono")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .isEqualTo("Hello Reactive World - Processed by Mono");
    }

    @Test
    void testGetFluxExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateFluxOperations())
                .thenReturn(Flux.just("apple (filtered)", "cherry (filtered)", "elderberry (filtered)"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/flux")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .hasSize(3)
                .contains("apple (filtered)", "cherry (filtered)", "elderberry (filtered)");
    }

    @Test
    void testGetZipExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateZip())
                .thenReturn(Flux.just(
                        "Name: Alice, Age: 25, City: New York",
                        "Name: Bob, Age: 30, City: London",
                        "Name: Charlie, Age: 35, City: Tokyo"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/zip")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .hasSize(3);
    }

    @Test
    void testGetMergeExample() {
        // Mock the service method with delayed elements
        when(reactorDemoService.demonstrateMerge())
                .thenReturn(Flux.just("A1", "A2", "A3", "B1", "B2", "B3"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/merge")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .hasSize(6);
    }

    @Test
    void testGetErrorResumeExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateErrorHandlingResume())
                .thenReturn(Mono.just("Success: Data processed"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/error-resume")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .isEqualTo("Success: Data processed");
    }

    @Test
    void testGetErrorReturnExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateErrorHandlingReturn())
                .thenReturn(Mono.just("Data processed successfully"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/error-return")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .isEqualTo("Data processed successfully");
    }

    @Test
    void testGetSchedulersExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateSchedulers())
                .thenReturn(Flux.just("task1 - CPU processed", "task2 - CPU processed",
                                    "task3 - CPU processed", "task4 - CPU processed"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/schedulers")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .hasSize(4);
    }

    @Test
    void testGetBlockingBridgeExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateBlockingBridge())
                .thenReturn(Mono.just("Blocking operation result"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/blocking-bridge")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .isEqualTo("Blocking operation result");
    }

    @Test
    void testGetFutureBridgeExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateCompletableFutureBridge())
                .thenReturn(Mono.just("Async operation result"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/future-bridge")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .isEqualTo("Async operation result");
    }

    @Test
    void testGetComplexPipelineExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateComplexPipeline())
                .thenReturn(Flux.just("Number: 1", "Number: 2", "Number: 4", "Number: 5", "Number: 6"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/complex")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .hasSize(5);
    }

    @Test
    void testGetFlatMapExample() {
        // Mock the service method
        when(reactorDemoService.demonstrateFlatMap())
                .thenReturn(Flux.just(
                        "Details for user1 - Name: USER1, Age: 6",
                        "Details for user2 - Name: USER2, Age: 7",
                        "Details for user3 - Name: USER3, Age: 8"));

        // Test the endpoint
        webTestClient.get()
                .uri("/reactor/flatmap")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .hasSize(3);
    }

    @Test
    void testStreamingEndpoint() {
        // Mock the service method for SSE
        Flux<String> streamingFlux = Flux.interval(Duration.ofSeconds(1))
                .map(i -> String.format("Event #%d at %s", i + 1, java.time.LocalDateTime.now()))
                .take(3);

        // Note: This test would need a more sophisticated mock setup for SSE
        // For demonstration purposes, we'll test the basic structure

        webTestClient.get()
                .uri("/reactor/stream")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentType("text/event-stream;charset=UTF-8");
    }

    @Test
    void testNumbersStreamingEndpoint() {
        // Test the numbers streaming endpoint
        webTestClient.get()
                .uri("/reactor/numbers")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentType("text/event-stream;charset=UTF-8");
    }

    @Test
    void testEndpointWithDifferentContentTypes() {
        // Test JSON response
        webTestClient.get()
                .uri("/reactor/mono")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentType("text/plain;charset=UTF-8");
    }

    @Test
    void testErrorHandlingInController() {
        // Mock service to return error
        when(reactorDemoService.demonstrateMonoOperations())
                .thenReturn(Mono.error(new RuntimeException("Test error")));

        // Test that errors are handled gracefully
        webTestClient.get()
                .uri("/reactor/mono")
                .exchange()
                .expectStatus().is5xxServerError();
    }
}
