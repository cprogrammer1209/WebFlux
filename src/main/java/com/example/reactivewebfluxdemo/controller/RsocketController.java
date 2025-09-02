package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.service.ChatService;
import com.example.reactivewebfluxdemo.service.StockPriceService;
import lombok.RequiredArgsConstructor;
import org.springframework.messaging.handler.annotation.DestinationVariable;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.rsocket.RSocketRequester;
import org.springframework.messaging.rsocket.annotation.ConnectMapping;
import org.springframework.stereotype.Controller;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

/**
 * RSocket controller demonstrating reactive messaging patterns.
 *
 * This controller shows:
 * - Request-Response pattern
 * - Fire-and-Forget pattern
 * - Request-Stream pattern
 * - Channel (bidirectional stream) pattern
 * - Connection handling
 */
@Controller
@RequiredArgsConstructor
public class RsocketController {

    private final StockPriceService stockPriceService;
    private final ChatService chatService;
    private RSocketRequester rSocketRequester;

    /**
     * Handle RSocket connection establishment.
     * Demonstrates connection mapping and setup.
     */
    @ConnectMapping
    public Mono<Void> handleConnection(RSocketRequester requester) {
        this.rSocketRequester = requester;

        requester.rsocket()
                .onClose()
                .doOnNext(close -> {
                    System.out.println("RSocket connection closed");
                    this.rSocketRequester = null;
                })
                .subscribe();

        System.out.println("RSocket connection established");
        return Mono.empty();
    }

    /**
     * Request-Response pattern: Get current stock price.
     * Route: stocks.price.{symbol}
     */
    @MessageMapping("stocks.price.{symbol}")
    public Mono<StockPriceService.StockPrice> getStockPrice(@DestinationVariable String symbol) {
        return stockPriceService.getStockPrice(symbol)
                .next() // Get first/current price
                .doOnNext(price -> System.out.println("RSocket: Sent current price for " + symbol));
    }

    /**
     * Request-Stream pattern: Stream stock prices for a symbol.
     * Route: stocks.stream.{symbol}
     */
    @MessageMapping("stocks.stream.{symbol}")
    public Flux<StockPriceService.StockPrice> streamStockPrices(@DestinationVariable String symbol) {
        return stockPriceService.getStockPrice(symbol)
                .doOnSubscribe(sub -> System.out.println("RSocket: Started streaming prices for " + symbol))
                .doOnCancel(() -> System.out.println("RSocket: Stopped streaming prices for " + symbol));
    }

    /**
     * Request-Stream pattern: Stream all stock prices.
     * Route: stocks.all
     */
    @MessageMapping("stocks.all")
    public Flux<StockPriceService.StockPrice> streamAllStockPrices() {
        return stockPriceService.getAllStockPrices()
                .doOnSubscribe(sub -> System.out.println("RSocket: Started streaming all stock prices"))
                .doOnCancel(() -> System.out.println("RSocket: Stopped streaming all stock prices"));
    }

    /**
     * Fire-and-Forget pattern: Send chat message.
     * Route: chat.send
     */
    @MessageMapping("chat.send")
    public Mono<Void> sendChatMessage(@Payload ChatMessageRequest message) {
        ChatService.ChatMessage chatMessage = new ChatService.ChatMessage();
        chatMessage.setUsername(message.getUsername());
        chatMessage.setContent(message.getContent());
        chatMessage.setTimestamp(LocalDateTime.now());

        chatService.sendGlobalMessage(chatMessage);

        System.out.println("RSocket: Sent chat message from " + message.getUsername());
        return Mono.empty();
    }

    /**
     * Request-Stream pattern: Stream chat messages.
     * Route: chat.stream
     */
    @MessageMapping("chat.stream")
    public Flux<ChatService.ChatMessage> streamChatMessages() {
        return chatService.getGlobalMessageStream()
                .doOnSubscribe(sub -> System.out.println("RSocket: Started streaming chat messages"))
                .doOnCancel(() -> System.out.println("RSocket: Stopped streaming chat messages"));
    }

    /**
     * Channel pattern: Bidirectional chat communication.
     * Route: chat.channel
     */
    @MessageMapping("chat.channel")
    public Flux<ChatService.ChatMessage> chatChannel(Flux<ChatMessageRequest> messages) {
        return messages
                .doOnNext(message -> {
                    ChatService.ChatMessage chatMessage = new ChatService.ChatMessage();
                    chatMessage.setUsername(message.getUsername());
                    chatMessage.setContent(message.getContent());
                    chatMessage.setTimestamp(LocalDateTime.now());

                    chatService.sendGlobalMessage(chatMessage);

                    System.out.println("RSocket: Received message in channel from " + message.getUsername());
                })
                .flatMap(message -> chatService.getGlobalMessageStream());
    }

    /**
     * Request-Response pattern: Get system info.
     * Route: system.info
     */
    @MessageMapping("system.info")
    public Mono<SystemInfo> getSystemInfo() {
        return Mono.just(new SystemInfo(
                Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().totalMemory(),
                Runtime.getRuntime().freeMemory(),
                System.getProperty("java.version")
        ));
    }

    /**
     * Request-Stream pattern: Stream system metrics.
     * Route: system.metrics
     */
    @MessageMapping("system.metrics")
    public Flux<SystemMetrics> streamSystemMetrics() {
        return Flux.interval(java.time.Duration.ofSeconds(5))
                .map(tick -> new SystemMetrics(
                        System.currentTimeMillis(),
                        Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory(),
                        Runtime.getRuntime().availableProcessors()
                ))
                .doOnSubscribe(sub -> System.out.println("RSocket: Started streaming system metrics"))
                .doOnCancel(() -> System.out.println("RSocket: Stopped streaming system metrics"));
    }

    /**
     * Fire-and-Forget pattern: Log client activity.
     * Route: client.activity
     */
    @MessageMapping("client.activity")
    public Mono<Void> logClientActivity(@Payload ClientActivity activity) {
        System.out.println("RSocket: Client activity - " + activity.getAction() + " by " + activity.getClientId());
        return Mono.empty();
    }

    // DTO classes

    public static class ChatMessageRequest {
        private String username;
        private String content;

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getContent() { return content; }
        public void setContent(String content) { this.content = content; }
    }

    public static class SystemInfo {
        private final int processors;
        private final long totalMemory;
        private final long freeMemory;
        private final String javaVersion;

        public SystemInfo(int processors, long totalMemory, long freeMemory, String javaVersion) {
            this.processors = processors;
            this.totalMemory = totalMemory;
            this.freeMemory = freeMemory;
            this.javaVersion = javaVersion;
        }

        public int getProcessors() { return processors; }
        public long getTotalMemory() { return totalMemory; }
        public long getFreeMemory() { return freeMemory; }
        public String getJavaVersion() { return javaVersion; }
    }

    public static class SystemMetrics {
        private final long timestamp;
        private final long usedMemory;
        private final int availableProcessors;

        public SystemMetrics(long timestamp, long usedMemory, int availableProcessors) {
            this.timestamp = timestamp;
            this.usedMemory = usedMemory;
            this.availableProcessors = availableProcessors;
        }

        public long getTimestamp() { return timestamp; }
        public long getUsedMemory() { return usedMemory; }
        public int getAvailableProcessors() { return availableProcessors; }
    }

    public static class ClientActivity {
        private String clientId;
        private String action;

        public String getClientId() { return clientId; }
        public void setClientId(String clientId) { this.clientId = clientId; }
        public String getAction() { return action; }
        public void setAction(String action) { this.action = action; }
    }
}
