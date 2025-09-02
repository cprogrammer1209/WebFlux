package com.example.reactivewebfluxdemo.config;

import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Configuration for WebClient demonstrating reactive HTTP client setup.
 *
 * This configuration shows:
 * - Custom connection and read/write timeouts
 * - Request/response logging filters
 * - Connection pooling
 * - Error handling filters
 * - Custom HTTP client configuration
 */
@Slf4j
@Configuration
public class WebClientConfig {

    @Value("${webclient.connect-timeout:5000}")
    private int connectTimeout;

    @Value("${webclient.read-timeout:10000}")
    private int readTimeout;

    @Value("${webclient.max-connections:100}")
    private int maxConnections;

    /**
     * Configures the main WebClient bean with custom settings.
     * Demonstrates comprehensive WebClient configuration for production use.
     */
    @Bean
    public WebClient webClient() {
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeout)
                .responseTimeout(Duration.ofMillis(readTimeout))
                .doOnConnected(conn -> conn
                        .addHandlerLast(new ReadTimeoutHandler(readTimeout, TimeUnit.MILLISECONDS))
                        .addHandlerLast(new WriteTimeoutHandler(5000, TimeUnit.MILLISECONDS)))
                .compress(true) // Enable compression
                .keepAlive(true); // Enable keep-alive

        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .filter(logRequest()) // Request logging filter
                .filter(logResponse()) // Response logging filter
                .filter(errorHandlingFilter()) // Error handling filter
                .codecs(configurer -> configurer
                        .defaultCodecs()
                        .maxInMemorySize(2 * 1024 * 1024)) // 2MB max buffer
                .build();
    }

    /**
     * Request logging filter.
     * Logs outgoing requests for debugging and monitoring.
     */
    private ExchangeFilterFunction logRequest() {
        return ExchangeFilterFunction.ofRequestProcessor(clientRequest -> {
            log.info("WebClient Request: {} {} with headers: {}",
                    clientRequest.method(),
                    clientRequest.url(),
                    clientRequest.headers());
            return Mono.just(clientRequest);
        });
    }

    /**
     * Response logging filter.
     * Logs incoming responses for debugging and monitoring.
     */
    private ExchangeFilterFunction logResponse() {
        return ExchangeFilterFunction.ofResponseProcessor(clientResponse -> {
            log.info("WebClient Response: {} from {} with headers: {}",
                    clientResponse.statusCode(),
                    clientResponse.request() != null ? clientResponse.request().getURI() : "unknown",
                    clientResponse.headers());
            return Mono.just(clientResponse);
        });
    }

    /**
     * Error handling filter.
     * Demonstrates centralized error handling for WebClient calls.
     */
    private ExchangeFilterFunction errorHandlingFilter() {
        return ExchangeFilterFunction.ofResponseProcessor(clientResponse -> {
            if (clientResponse.statusCode().isError()) {
                log.error("WebClient error response: {} for request: {}",
                        clientResponse.statusCode(),
                        clientResponse.request() != null ? clientResponse.request().getURI() : "unknown");
            }
            return Mono.just(clientResponse);
        });
    }

    /**
     * Additional WebClient bean for external API calls.
     * Can be configured differently for external services.
     */
    @Bean
    public WebClient externalApiWebClient() {
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 10000) // Longer timeout for external APIs
                .responseTimeout(Duration.ofSeconds(30))
                .compress(true)
                .keepAlive(true);

        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .filter(logRequest())
                .filter(logResponse())
                .filter(errorHandlingFilter())
                .defaultHeader("User-Agent", "Reactive-WebFlux-Demo/1.0")
                .build();
    }

    /**
     * WebClient for internal service communication.
     * Optimized for low-latency internal calls.
     */
    @Bean
    public WebClient internalWebClient() {
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 1000) // Fast timeout for internal calls
                .responseTimeout(Duration.ofSeconds(5))
                .compress(false) // No compression for internal calls
                .keepAlive(true);

        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .filter(logRequest())
                .filter(logResponse())
                .baseUrl("http://localhost:8080") // Default to local service
                .build();
    }
}
