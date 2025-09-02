package com.example.reactivewebfluxdemo.reactor;

import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * REST Controller demonstrating Project Reactor concepts through HTTP endpoints.
 *
 * This controller exposes the ReactorDemoService methods as REST APIs to demonstrate:
 * - Mono responses (single items)
 * - Flux responses (streams of data)
 * - Error handling in reactive streams
 * - Scheduler usage and thread management
 * - Server-Sent Events (SSE) for streaming data
 */
@RestController
@RequestMapping("/reactor")
@RequiredArgsConstructor
public class ReactorDemoController {

    private final ReactorDemoService reactorDemoService;

    /**
     * Demonstrates Mono operations - returns a single item.
     * GET /reactor/mono
     */
    @GetMapping("/mono")
    public Mono<String> getMonoExample() {
        return reactorDemoService.demonstrateMonoOperations();
    }

    /**
     * Demonstrates Flux operations - returns a stream of items.
     * GET /reactor/flux
     */
    @GetMapping("/flux")
    public Flux<String> getFluxExample() {
        return reactorDemoService.demonstrateFluxOperations();
    }

    /**
     * Demonstrates flatMap operations with asynchronous processing.
     * GET /reactor/flatmap
     */
    @GetMapping("/flatmap")
    public Flux<String> getFlatMapExample() {
        return reactorDemoService.demonstrateFlatMap();
    }

    /**
     * Demonstrates zip operations combining multiple streams.
     * GET /reactor/zip
     */
    @GetMapping("/zip")
    public Flux<String> getZipExample() {
        return reactorDemoService.demonstrateZip();
    }

    /**
     * Demonstrates merge operations combining multiple streams.
     * GET /reactor/merge
     */
    @GetMapping("/merge")
    public Flux<String> getMergeExample() {
        return reactorDemoService.demonstrateMerge();
    }

    /**
     * Demonstrates error handling with onErrorResume.
     * GET /reactor/error-resume
     */
    @GetMapping("/error-resume")
    public Mono<String> getErrorResumeExample() {
        return reactorDemoService.demonstrateErrorHandlingResume();
    }

    /**
     * Demonstrates error handling with onErrorReturn.
     * GET /reactor/error-return
     */
    @GetMapping("/error-return")
    public Mono<String> getErrorReturnExample() {
        return reactorDemoService.demonstrateErrorHandlingReturn();
    }

    /**
     * Demonstrates scheduler usage for thread management.
     * GET /reactor/schedulers
     */
    @GetMapping("/schedulers")
    public Flux<String> getSchedulersExample() {
        return reactorDemoService.demonstrateSchedulers();
    }

    /**
     * Demonstrates bridging blocking operations in reactive streams.
     * GET /reactor/blocking-bridge
     */
    @GetMapping("/blocking-bridge")
    public Mono<String> getBlockingBridgeExample() {
        return reactorDemoService.demonstrateBlockingBridge();
    }

    /**
     * Demonstrates converting CompletableFuture to Mono.
     * GET /reactor/future-bridge
     */
    @GetMapping("/future-bridge")
    public Mono<String> getFutureBridgeExample() {
        return reactorDemoService.demonstrateCompletableFutureBridge();
    }

    /**
     * Demonstrates complex reactive pipeline with error handling.
     * GET /reactor/complex
     */
    @GetMapping("/complex")
    public Flux<String> getComplexPipelineExample() {
        return reactorDemoService.demonstrateComplexPipeline();
    }

    /**
     * Demonstrates Server-Sent Events (SSE) for streaming data.
     * SSE allows the server to push real-time updates to the client.
     * GET /reactor/stream
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> getStreamingExample() {
        return Flux.interval(Duration.ofSeconds(1))
                .map(i -> String.format("Event #%d at %s", i + 1,
                        java.time.LocalDateTime.now().toString()))
                .take(10) // Limit to 10 events
                .doOnNext(event -> System.out.println("Sending SSE: " + event));
    }

    /**
     * Demonstrates infinite streaming with numbers (useful for monitoring dashboards).
     * GET /reactor/numbers
     */
    @GetMapping(value = "/numbers", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Integer> getNumbersStream() {
        return Flux.range(1, Integer.MAX_VALUE)
                .delayElements(Duration.ofMillis(500))
                .doOnNext(num -> System.out.println("Streaming number: " + num));
    }
}
