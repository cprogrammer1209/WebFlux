package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.service.WebClientService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;

/**
 * REST Controller demonstrating WebClient reactive HTTP client operations.
 *
 * This controller shows:
 * - Basic GET/POST operations
 * - Error handling and retry patterns
 * - Streaming responses
 * - Authentication patterns
 * - Multiple concurrent requests
 * - Custom request configurations
 */
@RestController
@RequestMapping("/webclient")
@RequiredArgsConstructor
public class WebClientController {

    private final WebClientService webClientService;

    /**
     * GET /webclient/basic?url=https://api.example.com/data
     * Demonstrates basic GET request with WebClient
     */
    @GetMapping("/basic")
    public Mono<String> getBasicData(@RequestParam String url) {
        return webClientService.getBasicData(url);
    }

    /**
     * GET /webclient/with-headers?url=https://api.example.com/data
     * Demonstrates GET request with custom headers
     */
    @GetMapping("/with-headers")
    public Mono<String> getDataWithHeaders(@RequestParam String url) {
        Map<String, String> headers = new HashMap<>();
        headers.put("Accept", "application/json");
        headers.put("X-API-Key", "demo-key");
        headers.put("X-Request-ID", "req-" + System.currentTimeMillis());

        return webClientService.getDataWithHeaders(url, headers);
    }

    /**
     * POST /webclient/post?url=https://api.example.com/data
     * Demonstrates POST request with JSON body
     */
    @PostMapping("/post")
    public Mono<String> postData(@RequestParam String url, @RequestBody Map<String, Object> requestBody) {
        return webClientService.postData(url, requestBody);
    }

    /**
     * PUT /webclient/put?url=https://api.example.com/data/1
     * Demonstrates PUT request for updating resources
     */
    @PutMapping("/put")
    public Mono<String> updateData(@RequestParam String url, @RequestBody Map<String, Object> requestBody) {
        return webClientService.updateData(url, requestBody);
    }

    /**
     * DELETE /webclient/delete?url=https://api.example.com/data/1
     * Demonstrates DELETE request
     */
    @DeleteMapping("/delete")
    public Mono<Void> deleteResource(@RequestParam String url) {
        return webClientService.deleteResource(url);
    }

    /**
     * GET /webclient/retry?url=https://api.example.com/data
     * Demonstrates retry pattern with error handling
     */
    @GetMapping("/retry")
    public Mono<String> getDataWithRetry(@RequestParam String url) {
        return webClientService.getDataWithRetry(url);
    }

    /**
     * GET /webclient/stream?url=https://api.example.com/stream
     * Demonstrates streaming GET request with Server-Sent Events
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamData(@RequestParam String url) {
        return webClientService.streamData(url);
    }

    /**
     * GET /webclient/auth-bearer?url=https://api.example.com/data&token=abc123
     * Demonstrates authenticated request with Bearer token
     */
    @GetMapping("/auth-bearer")
    public Mono<String> getAuthenticatedData(@RequestParam String url, @RequestParam String token) {
        return webClientService.getAuthenticatedData(url, token);
    }

    /**
     * GET /webclient/auth-basic?url=https://api.example.com/data&username=user&password=pass
     * Demonstrates authenticated request with Basic Auth
     */
    @GetMapping("/auth-basic")
    public Mono<String> getBasicAuthData(@RequestParam String url,
                                       @RequestParam String username,
                                       @RequestParam String password) {
        return webClientService.getBasicAuthData(url, username, password);
    }

    /**
     * GET /webclient/multiple?url1=https://api1.com/data&url2=https://api2.com/data
     * Demonstrates multiple concurrent requests
     */
    @GetMapping("/multiple")
    public Flux<String> getMultipleEndpoints(@RequestParam String[] urls) {
        return webClientService.getMultipleEndpoints(urls);
    }

    /**
     * GET /webclient/query-params?baseUrl=https://api.example.com/search&param1=value1&param2=value2
     * Demonstrates request with query parameters
     */
    @GetMapping("/query-params")
    public Mono<String> getDataWithQueryParams(@RequestParam String baseUrl,
                                             @RequestParam Map<String, String> queryParams) {
        return webClientService.getDataWithQueryParams(baseUrl, queryParams);
    }

    /**
     * GET /webclient/path-variables?baseUrl=https://api.example.com/users/{userId}/posts/{postId}&userId=123&postId=456
     * Demonstrates request with path variables
     */
    @GetMapping("/path-variables")
    public Mono<String> getDataWithPathVariables(@RequestParam String baseUrl,
                                               @RequestParam String... pathVariables) {
        return webClientService.getDataWithPathVariables(baseUrl, pathVariables);
    }

    /**
     * POST /webclient/complex?url=https://api.example.com/data&method=POST
     * Demonstrates complex request with custom body, headers, and method
     */
    @PostMapping("/complex")
    public Mono<String> makeComplexRequest(@RequestParam String url,
                                         @RequestParam String method,
                                         @RequestBody Map<String, Object> requestBody) {
        Map<String, String> headers = new HashMap<>();
        headers.put("Content-Type", "application/json");
        headers.put("Authorization", "Bearer demo-token");

        return webClientService.makeComplexRequest(url, requestBody, String.class, headers, method);
    }

    /**
     * GET /webclient/full-response?url=https://api.example.com/data
     * Demonstrates access to full response details (status, headers, body)
     */
    @GetMapping("/full-response")
    public Mono<WebClientService.ApiResponse<String>> getFullResponse(@RequestParam String url) {
        return webClientService.getFullResponse(url);
    }

    /**
     * GET /webclient/circuit-breaker?url=https://api.example.com/data
     * Demonstrates circuit breaker pattern
     */
    @GetMapping("/circuit-breaker")
    public Mono<String> getDataWithCircuitBreaker(@RequestParam String url) {
        return webClientService.getDataWithCircuitBreaker(url);
    }

    /**
     * GET /webclient/external?apiName=jsonplaceholder&endpoint=/posts/1
     * Demonstrates calling external APIs
     */
    @GetMapping("/external")
    public Mono<String> callExternalApi(@RequestParam String apiName, @RequestParam String endpoint) {
        return webClientService.callExternalApi(apiName, endpoint);
    }

    /**
     * GET /webclient/jsonplaceholder
     * Demonstrates calling JSONPlaceholder API (real external API)
     */
    @GetMapping("/jsonplaceholder")
    public Mono<String> callJsonPlaceholder() {
        return webClientService.callExternalApi("jsonplaceholder", "/posts/1");
    }

    /**
     * GET /webclient/github
     * Demonstrates calling GitHub API (real external API)
     */
    @GetMapping("/github")
    public Mono<String> callGitHubApi() {
        return webClientService.callExternalApi("github", "/users/octocat");
    }

    /**
     * POST /webclient/user-data
     * Demonstrates posting user data to external service
     */
    @PostMapping("/user-data")
    public Mono<String> postUserData(@RequestBody Map<String, Object> userData) {
        // Simulate posting to external user service
        String url = "https://jsonplaceholder.typicode.com/users";
        return webClientService.postData(url, userData);
    }
}
