package com.example.reactivewebfluxdemo.handler;

import com.example.reactivewebfluxdemo.service.StockPriceService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * WebSocket handler for real-time stock price streaming.
 *
 * This handler demonstrates:
 * - Subscription-based data streaming
 * - Custom client requests for specific data
 * - Reactive WebSocket message handling
 * - Real-time financial data broadcasting
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StockWebSocketHandler implements WebSocketHandler {

    private final StockPriceService stockPriceService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        String sessionId = session.getId();

        // Handle incoming subscription requests
        Mono<Void> input = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .flatMap(message -> handleSubscriptionRequest(session, message))
                .doOnError(error -> log.error("Error handling subscription in session {}: {}", sessionId, error.getMessage()))
                .doFinally(signal -> log.info("Stock WebSocket session {} ended", sessionId))
                .then();

        // Start with default stream (all stocks)
        Mono<Void> output = session.send(
                stockPriceService.getAllStockPrices()
                        .map(stockPrice -> {
                            try {
                                return objectMapper.writeValueAsString(stockPrice);
                            } catch (JsonProcessingException e) {
                                log.error("Error serializing stock price: {}", e.getMessage());
                                return "{\"error\":\"Serialization failed\"}";
                            }
                        })
                        .map(session::textMessage)
                        .doOnSubscribe(sub -> log.info("Client {} subscribed to stock stream", sessionId))
                        .doOnCancel(() -> log.info("Client {} unsubscribed from stock stream", sessionId))
        );

        return Mono.zip(input, output).then();
    }

    /**
     * Handle incoming subscription requests from clients.
     */
    private Mono<Void> handleSubscriptionRequest(WebSocketSession session, String message) {
        try {
            SubscriptionRequest request = objectMapper.readValue(message, SubscriptionRequest.class);
            String sessionId = session.getId();

            switch (request.getType()) {
                case "subscribe_symbol":
                    return handleSymbolSubscription(session, request);

                case "subscribe_all":
                    return handleAllSymbolsSubscription(session);

                case "unsubscribe":
                    return handleUnsubscribe(session, request);

                case "get_available":
                    return handleGetAvailableSymbols(session);

                default:
                    log.warn("Unknown subscription type: {} from session {}", request.getType(), sessionId);
                    return sendErrorMessage(session, "Unknown subscription type: " + request.getType());
            }

        } catch (JsonProcessingException e) {
            log.error("Error parsing subscription request: {} - {}", message, e.getMessage());
            return sendErrorMessage(session, "Invalid subscription request format");
        }
    }

    /**
     * Handle subscription to a specific stock symbol.
     */
    private Mono<Void> handleSymbolSubscription(WebSocketSession session, SubscriptionRequest request) {
        String symbol = request.getSymbol();
        if (symbol == null || symbol.isEmpty()) {
            return sendErrorMessage(session, "Symbol is required for symbol subscription");
        }

        log.info("Client {} subscribing to symbol: {}", session.getId(), symbol);

        // Switch to symbol-specific stream
        return session.send(
                stockPriceService.getStockPrice(symbol)
                        .map(stockPrice -> {
                            try {
                                return objectMapper.writeValueAsString(stockPrice);
                            } catch (JsonProcessingException e) {
                                log.error("Error serializing stock price: {}", e.getMessage());
                                return "{\"error\":\"Serialization failed\"}";
                            }
                        })
                        .map(session::textMessage)
                        .onErrorResume(error -> {
                            log.error("Error streaming symbol {}: {}", symbol, error.getMessage());
                            return Mono.just(session.textMessage("{\"error\":\"Symbol not found: " + symbol + "\"}"));
                        })
        );
    }

    /**
     * Handle subscription to all symbols.
     */
    private Mono<Void> handleAllSymbolsSubscription(WebSocketSession session) {
        log.info("Client {} subscribing to all symbols", session.getId());

        return session.send(
                stockPriceService.getAllStockPrices()
                        .map(stockPrice -> {
                            try {
                                return objectMapper.writeValueAsString(stockPrice);
                            } catch (JsonProcessingException e) {
                                log.error("Error serializing stock price: {}", e.getMessage());
                                return "{\"error\":\"Serialization failed\"}";
                            }
                        })
                        .map(session::textMessage)
        );
    }

    /**
     * Handle unsubscribe request.
     */
    private Mono<Void> handleUnsubscribe(WebSocketSession session, SubscriptionRequest request) {
        log.info("Client {} unsubscribed", session.getId());

        // Send confirmation message
        try {
            UnsubscribeResponse response = new UnsubscribeResponse("unsubscribed", "Successfully unsubscribed");
            String responseJson = objectMapper.writeValueAsString(response);
            return session.send(Mono.just(session.textMessage(responseJson)));
        } catch (JsonProcessingException e) {
            log.error("Error creating unsubscribe response: {}", e.getMessage());
            return Mono.empty();
        }
    }

    /**
     * Handle request for available symbols.
     */
    private Mono<Void> handleGetAvailableSymbols(WebSocketSession session) {
        log.info("Client {} requested available symbols", session.getId());

        try {
            List<String> symbols = stockPriceService.getAvailableSymbols();
            AvailableSymbolsResponse response = new AvailableSymbolsResponse(symbols);
            String responseJson = objectMapper.writeValueAsString(response);
            return session.send(Mono.just(session.textMessage(responseJson)));
        } catch (JsonProcessingException e) {
            log.error("Error creating available symbols response: {}", e.getMessage());
            return sendErrorMessage(session, "Error retrieving available symbols");
        }
    }

    /**
     * Send error message back to client.
     */
    private Mono<Void> sendErrorMessage(WebSocketSession session, String errorMessage) {
        try {
            ErrorResponse error = new ErrorResponse("error", errorMessage);
            String errorJson = objectMapper.writeValueAsString(error);
            return session.send(Mono.just(session.textMessage(errorJson)));
        } catch (JsonProcessingException e) {
            log.error("Error creating error message: {}", e.getMessage());
            return Mono.empty();
        }
    }

    /**
     * DTO for subscription requests.
     */
    public static class SubscriptionRequest {
        private String type; // subscribe_symbol, subscribe_all, unsubscribe, get_available
        private String symbol;

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
    }

    /**
     * DTO for error responses.
     */
    public static class ErrorResponse {
        private final String type = "error";
        private final String message;

        public ErrorResponse(String type, String message) {
            this.message = message;
        }

        public String getType() { return type; }
        public String getMessage() { return message; }
    }

    /**
     * DTO for unsubscribe responses.
     */
    public static class UnsubscribeResponse {
        private final String type;
        private final String message;

        public UnsubscribeResponse(String type, String message) {
            this.type = type;
            this.message = message;
        }

        public String getType() { return type; }
        public String getMessage() { return message; }
    }

    /**
     * DTO for available symbols response.
     */
    public static class AvailableSymbolsResponse {
        private final String type = "available_symbols";
        private final List<String> symbols;

        public AvailableSymbolsResponse(List<String> symbols) {
            this.symbols = symbols;
        }

        public String getType() { return type; }
        public List<String> getSymbols() { return symbols; }
    }
}
