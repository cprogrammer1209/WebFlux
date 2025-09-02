package com.example.reactivewebfluxdemo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Main Spring Boot application class for the Reactive WebFlux Demo.
 *
 * This application demonstrates comprehensive reactive programming concepts using:
 * - Spring WebFlux for reactive web development
 * - Project Reactor (Mono/Flux) for reactive streams
 * - Reactive databases (R2DBC PostgreSQL, Reactive MongoDB)
 * - Reactive security, testing, and observability
 *
 * Key Features Demonstrated:
 * - Reactive streams with Mono and Flux
 * - Non-blocking I/O operations
 * - Reactive database access
 * - Real-time communication (WebSocket, SSE, RSocket)
 * - Reactive security with JWT
 * - Comprehensive testing strategies
 * - Performance monitoring and observability
 */
@SpringBootApplication
public class ReactiveWebfluxDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(ReactiveWebfluxDemoApplication.class, args);
    }
}