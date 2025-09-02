package com.example.reactivewebfluxdemo.config;

import com.example.reactivewebfluxdemo.handler.ChatWebSocketHandler;
import com.example.reactivewebfluxdemo.handler.StockWebSocketHandler;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration for WebSocket endpoints in Spring WebFlux.
 *
 * This configuration shows:
 * - WebSocket handler mapping
 * - Multiple WebSocket endpoints
 * - Reactive WebSocket handling
 * - STOMP protocol support
 */
@Configuration
@RequiredArgsConstructor
public class WebSocketConfig {

    private final ChatWebSocketHandler chatWebSocketHandler;
    private final StockWebSocketHandler stockWebSocketHandler;

    /**
     * Configure WebSocket handler mapping.
     * Maps URL paths to WebSocket handlers.
     */
    @Bean
    public HandlerMapping webSocketHandlerMapping() {
        Map<String, WebSocketHandler> map = new HashMap<>();

        // Chat WebSocket endpoint
        map.put("/ws/chat", chatWebSocketHandler);

        // Stock price WebSocket endpoint
        map.put("/ws/stocks", stockWebSocketHandler);

        // Additional WebSocket endpoints can be added here
        // map.put("/ws/notifications", notificationWebSocketHandler);

        SimpleUrlHandlerMapping handlerMapping = new SimpleUrlHandlerMapping();
        handlerMapping.setUrlMap(map);
        handlerMapping.setOrder(1); // Before annotated controllers

        return handlerMapping;
    }

    /**
     * WebSocket handler adapter for reactive WebSocket support.
     */
    @Bean
    public WebSocketHandlerAdapter handlerAdapter() {
        return new WebSocketHandlerAdapter();
    }
}
