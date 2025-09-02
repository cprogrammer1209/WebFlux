package com.example.reactivewebfluxdemo.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Map;

/**
 * Service demonstrating WebClient usage for reactive HTTP client operations.
 *
 * This service shows:
 * - Basic GET/POST/PUT/DELETE operations
 * - Error handling and retry patterns
 * - Streaming responses
 * - Request/response filtering
 * - Timeout and connection management
 * - Authentication patterns
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class WebClientService {

    private final WebClient webClient;

    /**
     * Basic GET request with error handling
     * Demonstrates simple reactive HTTP GET operation
     */
    public Mono<String> getBasicData(String url) {
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(response -> log.info("Received response from: {}", url))
                .doOnError(error -> log.error("Error calling {}: {}", url, error.getMessage()))
                .onErrorResume(WebClientException.class,
                        ex -> Mono.just("Fallback response due to error: " + ex.getMessage()));
    }

    /**
     * GET request with custom headers and timeout
     */
    public Mono<String> getDataWithHeaders(String url, Map<String, String> headers) {
        return webClient.get()
                .uri(url)
                .headers(httpHeaders -> headers.forEach(httpHeaders::set))
                .httpRequest(httpRequest -> {
                    // Add custom request configuration
                    httpRequest.getHeaders().setAccept(java.util.List.of(MediaType.APPLICATION_JSON));
                })
                .retrieve()
                .bodyToMono(String.class)
                .timeout(Duration.ofSeconds(10))
                .doOnNext(response -> log.info("Received response with custom headers from: {}", url));
    }

    /**
     * POST request with JSON body
     * Demonstrates reactive POST operations with request body
     */
    public <T> Mono<String> postData(String url, T requestBody) {
        return webClient.post()
                .uri(url)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(response -> log.info("Posted data to: {} and received response", url))
                .onErrorResume(error -> {
                    log.error("Error posting to {}: {}", url, error.getMessage());
                    return Mono.just("Error response: " + error.getMessage());
                });
    }

    /**
     * PUT request for updating resources
     */
    public <T> Mono<String> updateData(String url, T requestBody) {
        return webClient.put()
                .uri(url)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(response -> log.info("Updated resource at: {}", url));
    }

    /**
     * DELETE request
     */
    public Mono<Void> deleteResource(String url) {
        return webClient.delete()
                .uri(url)
                .retrieve()
                .toBodilessEntity()
                .then()
                .doOnSuccess(v -> log.info("Deleted resource at: {}", url));
    }

    /**
     * Advanced error handling with retry
     * Demonstrates retry patterns and custom error handling
     */
    public Mono<String> getDataWithRetry(String url) {
        return webClient.get()
                .uri(url)
                .retrieve()
                .onStatus(HttpStatus::is4xxClientError, response ->
                        Mono.error(new RuntimeException("Client error: " + response.statusCode())))
                .onStatus(HttpStatus::is5xxServerError, response ->
                        Mono.error(new RuntimeException("Server error: " + response.statusCode())))
                .bodyToMono(String.class)
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .maxBackoff(Duration.ofSeconds(10))
                        .filter(throwable -> throwable instanceof WebClientException))
                .doOnNext(response -> log.info("Successfully retrieved data with retry from: {}", url))
                .onErrorResume(error -> {
                    log.error("Failed after retries for {}: {}", url, error.getMessage());
                    return Mono.just("Fallback data after retries");
                });
    }

    /**
     * Streaming GET request
     * Demonstrates handling streaming responses
     */
    public Flux<String> streamData(String url) {
        return webClient.get()
                .uri(url)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .retrieve()
                .bodyToFlux(String.class)
                .doOnNext(chunk -> log.debug("Received streaming chunk: {}", chunk))
                .doOnComplete(() -> log.info("Completed streaming from: {}", url))
                .onErrorResume(error -> {
                    log.error("Error in streaming from {}: {}", url, error.getMessage());
                    return Flux.just("Error chunk: " + error.getMessage());
                });
    }

    /**
     * Request with authentication (Bearer token)
     */
    public Mono<String> getAuthenticatedData(String url, String token) {
        return webClient.get()
                .uri(url)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(response -> log.info("Retrieved authenticated data from: {}", url));
    }

    /**
     * Request with basic authentication
     */
    public Mono<String> getBasicAuthData(String url, String username, String password) {
        return webClient.get()
                .uri(url)
                .headers(headers -> headers.setBasicAuth(username, password))
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(response -> log.info("Retrieved basic auth data from: {}", url));
    }

    /**
     * Multiple concurrent requests
     * Demonstrates parallel reactive operations
     */
    public Flux<String> getMultipleEndpoints(String[] urls) {
        return Flux.fromArray(urls)
                .flatMap(url -> getBasicData(url)
                        .map(response -> "URL: " + url + " -> Response: " + response))
                .doOnNext(result -> log.info("Completed request: {}", result));
    }

    /**
     * Request with query parameters
     */
    public Mono<String> getDataWithQueryParams(String baseUrl, Map<String, String> queryParams) {
        return webClient.get()
                .uri(uriBuilder -> {
                    uriBuilder.path(baseUrl);
                    queryParams.forEach(uriBuilder::queryParam);
                    return uriBuilder.build();
                })
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(response -> log.info("Retrieved data with query params from: {}", baseUrl));
    }

    /**
     * Request with path variables
     */
    public Mono<String> getDataWithPathVariables(String baseUrl, String... pathVariables) {
        return webClient.get()
                .uri(baseUrl, pathVariables)
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(response -> log.info("Retrieved data with path variables from: {}", baseUrl));
    }

    /**
     * Complex request with custom request body and headers
     */
    public <T, R> Mono<R> makeComplexRequest(String url, T requestBody, Class<R> responseType,
                                             Map<String, String> headers, String method) {

        WebClient.RequestBodySpec requestSpec;

        switch (method.toUpperCase()) {
            case "POST":
                requestSpec = webClient.post().uri(url);
                break;
            case "PUT":
                requestSpec = webClient.put().uri(url);
                break;
            case "PATCH":
                requestSpec = webClient.patch().uri(url);
                break;
            default:
                requestSpec = webClient.get().uri(url);
        }

        return requestSpec
                .contentType(MediaType.APPLICATION_JSON)
                .headers(httpHeaders -> headers.forEach(httpHeaders::set))
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono(responseType)
                .doOnNext(response -> log.info("Completed {} request to: {}", method, url));
    }

    /**
     * Request with custom response handling
     * Demonstrates access to full response details
     */
    public Mono<ApiResponse<String>> getFullResponse(String url) {
        return webClient.get()
                .uri(url)
                .exchangeToMono(response -> {
                    if (response.statusCode().is2xxSuccessful()) {
                        return response.bodyToMono(String.class)
                                .map(body -> new ApiResponse<>(response.statusCode().value(),
                                                             response.headers().asHttpHeaders(),
                                                             body,
                                                             null));
                    } else {
                        return response.bodyToMono(String.class)
                                .flatMap(errorBody -> Mono.error(new RuntimeException(
                                        "API error: " + response.statusCode() + " - " + errorBody)));
                    }
                })
                .onErrorResume(error -> Mono.just(new ApiResponse<>(0, null, null, error.getMessage())));
    }

    /**
     * Circuit breaker pattern simulation
     * Demonstrates resilience patterns in reactive clients
     */
    public Mono<String> getDataWithCircuitBreaker(String url) {
        return getBasicData(url)
                .transformDeferred(this::applyCircuitBreakerLogic)
                .doOnNext(response -> log.info("Circuit breaker protected call to: {}", url));
    }

    /**
     * Simulated circuit breaker logic (in real app, use Resilience4J)
     */
    private Mono<String> applyCircuitBreakerLogic(Mono<String> mono) {
        return mono.onErrorResume(error -> {
            log.warn("Circuit breaker triggered for error: {}", error.getMessage());
            return Mono.just("Circuit breaker fallback response");
        });
    }

    /**
     * WebClient for external API calls (simulated)
     * Demonstrates calling real external services
     */
    public Mono<String> callExternalApi(String apiName, String endpoint) {
        String baseUrl = getApiBaseUrl(apiName);
        return webClient.get()
                .uri(baseUrl + endpoint)
                .retrieve()
                .bodyToMono(String.class)
                .timeout(Duration.ofSeconds(30))
                .retryWhen(Retry.backoff(2, Duration.ofSeconds(2)))
                .doOnNext(response -> log.info("Called external API {}: {}", apiName, endpoint));
    }

    /**
     * Helper method to get API base URLs
     */
    private String getApiBaseUrl(String apiName) {
        // In real application, this would come from configuration
        switch (apiName.toLowerCase()) {
            case "jsonplaceholder":
                return "https://jsonplaceholder.typicode.com";
            case "github":
                return "https://api.github.com";
            default:
                return "http://localhost:8080";
        }
    }

    /**
     * DTO for API response details
     */
    public static class ApiResponse<T> {
        private final int statusCode;
        private final HttpHeaders headers;
        private final T body;
        private final String error;

        public ApiResponse(int statusCode, HttpHeaders headers, T body, String error) {
            this.statusCode = statusCode;
            this.headers = headers;
            this.body = body;
            this.error = error;
        }

        public int getStatusCode() { return statusCode; }
        public HttpHeaders getHeaders() { return headers; }
        public T getBody() { return body; }
        public String getError() { return error; }
        public boolean isSuccessful() { return statusCode >= 200 && statusCode < 300; }
    }
}
