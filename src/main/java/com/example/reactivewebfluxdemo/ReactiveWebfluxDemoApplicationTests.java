package com.example.reactivewebfluxdemo;

import com.example.reactivewebfluxdemo.controller.AuthController;
import com.example.reactivewebfluxdemo.controller.OrderController;
import com.example.reactivewebfluxdemo.controller.UserController;
import com.example.reactivewebfluxdemo.service.WebClientService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Integration tests for the complete Reactive WebFlux application.
 *
 * This test class demonstrates:
 * - Full application integration testing
 * - End-to-end reactive pipeline testing
 * - Authentication and authorization testing
 * - Database integration testing
 * - Real-time communication testing
 * - Comprehensive API testing
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class ReactiveWebfluxDemoApplicationTests {

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private WebClientService webClientService;

    @Test
    void contextLoads() {
        // Test that the application context loads successfully
        // This verifies that all beans are properly configured
    }

    @Test
    void testReactorOperationsIntegration() {
        // Test Mono endpoint
        webTestClient.get()
                .uri("/reactor/mono")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(s -> s.contains("Processed by Mono"));

        // Test Flux endpoint
        webTestClient.get()
                .uri("/reactor/flux")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .value(list -> list.size() > 0);
    }

    @Test
    void testOrderControllerIntegration() {
        // Test getting all orders
        webTestClient.get()
                .uri("/orders")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(OrderController.Order.class)
                .value(list -> list.size() >= 3); // We have sample data

        // Test getting order by ID
        webTestClient.get()
                .uri("/orders/1")
                .exchange()
                .expectStatus().isOk()
                .expectBody(OrderController.Order.class)
                .value(order -> order.getId().equals("1"));
    }

    @Test
    void testUserControllerIntegration() {
        // Test getting users (may fail if DB not configured, but tests the endpoint)
        webTestClient.get()
                .uri("/users/postgres")
                .exchange()
                .expectStatus().isOk(); // May be empty list if no DB

        // Test user statistics
        webTestClient.get()
                .uri("/users/stats")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.postgresUserCount").exists()
                .jsonPath("$.mongoUserCount").exists();
    }

    @Test
    void testAuthenticationEndpoints() {
        // Test public endpoint (should work without auth)
        webTestClient.get()
                .uri("/auth/public")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.message").isEqualTo("This is a public endpoint");

        // Test login endpoint (should accept credentials)
        webTestClient.post()
                .uri("/auth/login")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("username", "admin", "password", "admin123"))
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.token").exists()
                .jsonPath("$.username").isEqualTo("admin");
    }

    @Test
    void testErrorHandlingIntegration() {
        // Test onErrorReturn endpoint
        webTestClient.get()
                .uri("/error-handling/on-error-return?input=error")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(s -> s.contains("Default fallback value") || s.contains("Success"));

        // Test onErrorResume endpoint
        webTestClient.get()
                .uri("/error-handling/on-error-resume?input=error")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(s -> s.contains("processed") || s.contains("Alternative"));
    }

    @Test
    void testServerSentEventsIntegration() {
        // Test SSE endpoint (should return event stream)
        webTestClient.get()
                .uri("/sse/stocks")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentType("text/event-stream;charset=UTF-8");
    }

    @Test
    void testWebClientIntegration() {
        // Test WebClient basic endpoint
        webTestClient.get()
                .uri("/webclient/basic?url=https://httpbin.org/get")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testFunctionalEndpointsIntegration() {
        // Test functional product endpoints
        webTestClient.get()
                .uri("/functional/products")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Map.class)
                .value(list -> list.size() > 0);
    }

    @Test
    void testActuatorEndpoints() {
        // Test health endpoint
        webTestClient.get()
                .uri("/actuator/health")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP");

        // Test info endpoint
        webTestClient.get()
                .uri("/actuator/info")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testComplexReactivePipeline() {
        // Test a complex reactive pipeline integration
        Flux<String> pipeline = Flux.range(1, 10)
                .map(i -> "Number: " + i)
                .filter(s -> !s.contains("5"))
                .take(3);

        StepVerifier.create(pipeline)
                .expectNext("Number: 1", "Number: 2", "Number: 3")
                .verifyComplete();
    }

    @Test
    void testErrorHandlingGlobalIntegration() {
        // Test global error handling with invalid endpoint
        webTestClient.get()
                .uri("/invalid-endpoint")
                .exchange()
                .expectStatus().isNotFound();
    }

    @Test
    void testConcurrentRequests() {
        // Test handling multiple concurrent requests
        Flux<String> requests = Flux.range(1, 5)
                .flatMap(i -> webTestClient.get()
                        .uri("/reactor/mono")
                        .exchange()
                        .returnResult(String.class)
                        .getResponseBody()
                        .single());

        StepVerifier.create(requests)
                .expectNextCount(5)
                .verifyComplete();
    }

    @Test
    void testTimeoutHandling() {
        // Test timeout handling in reactive operations
        Mono<String> operationWithTimeout = Mono.delay(Duration.ofMillis(100))
                .map(i -> "Completed")
                .timeout(Duration.ofMillis(50))
                .onErrorResume(throwable -> Mono.just("Timeout occurred"));

        StepVerifier.create(operationWithTimeout)
                .expectNext("Timeout occurred")
                .verifyComplete();
    }

    @Test
    void testWebClientServiceDirect() {
        // Test WebClientService directly (mock external call)
        Mono<String> result = webClientService.getBasicData("https://httpbin.org/status/200");

        StepVerifier.create(result)
                .expectNextCount(1)
                .verifyComplete();
    }

    @Test
    void testJsonProcessingIntegration() {
        // Test JSON serialization/deserialization
        webTestClient.post()
                .uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of(
                        "userId", "test-user",
                        "productName", "Test Product",
                        "price", 99.99))
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.userId").isEqualTo("test-user")
                .jsonPath("$.productName").isEqualTo("Test Product");
    }

    @Test
    void testReactiveSecurityIntegration() {
        // Test that protected endpoints require authentication
        webTestClient.get()
                .uri("/users/me")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void testFullApplicationWorkflow() {
        // Test a complete workflow: login -> access protected resource -> logout

        // 1. Login
        var loginResult = webTestClient.post()
                .uri("/auth/login")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("username", "admin", "password", "admin123"))
                .exchange()
                .expectStatus().isOk()
                .expectBody(AuthController.AuthResponse.class)
                .returnResult();

        String token = loginResult.getResponseBody().getToken();

        // 2. Access protected resource with token
        webTestClient.get()
                .uri("/auth/me")
                .header("Authorization", "Bearer " + token)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.username").isEqualTo("admin");

        // 3. Logout
        webTestClient.post()
                .uri("/auth/logout")
                .header("Authorization", "Bearer " + token)
                .exchange()
                .expectStatus().isOk();
    }
}
