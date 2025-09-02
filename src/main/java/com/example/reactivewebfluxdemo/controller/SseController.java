package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.service.ChatService;
import com.example.reactivewebfluxdemo.service.StockPriceService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * REST Controller demonstrating Server-Sent Events (SSE) for real-time streaming.
 *
 * This controller shows:
 * - Stock price streaming
 * - Chat message streaming
 * - Server-Sent Events setup
 * - Real-time data broadcasting
 * - Event-driven reactive streams
 */
@RestController
@RequestMapping("/sse")
@RequiredArgsConstructor
public class SseController {

    private final StockPriceService stockPriceService;
    private final ChatService chatService;

    /**
     * GET /sse/stocks - Stream all stock prices in real-time
     * Demonstrates SSE for financial data streaming
     */
    @GetMapping(value = "/stocks", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamAllStockPrices() {
        return stockPriceService.getAllStockPrices()
                .map(stockPrice -> String.format(
                        "event: stock-update\ndata: {\"symbol\":\"%s\",\"price\":%s,\"change\":%s,\"timestamp\":\"%s\"}\n\n",
                        stockPrice.getSymbol(),
                        stockPrice.getPrice(),
                        stockPrice.getChange(),
                        stockPrice.getTimestamp()));
    }

    /**
     * GET /sse/stocks/{symbol} - Stream specific stock price updates
     * Demonstrates SSE for individual stock monitoring
     */
    @GetMapping(value = "/stocks/{symbol}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamStockPrice(@PathVariable String symbol) {
        return stockPriceService.getStockPrice(symbol)
                .map(stockPrice -> String.format(
                        "event: stock-update\ndata: {\"symbol\":\"%s\",\"price\":%s,\"change\":%s,\"timestamp\":\"%s\"}\n\n",
                        stockPrice.getSymbol(),
                        stockPrice.getPrice(),
                        stockPrice.getChange(),
                        stockPrice.getTimestamp()))
                .onErrorResume(error -> Flux.just(
                        String.format("event: error\ndata: {\"message\":\"%s\"}\n\n", error.getMessage())));
    }

    /**
     * GET /sse/stocks/current?symbols=AAPL,GOOGL,MSFT - Get current prices for multiple stocks
     * Demonstrates SSE for batch stock data
     */
    @GetMapping(value = "/stocks/current", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamCurrentStockPrices(@RequestParam List<String> symbols) {
        return stockPriceService.getCurrentStockPrices(symbols)
                .map(stockPrice -> String.format(
                        "event: current-price\ndata: {\"symbol\":\"%s\",\"price\":%s,\"timestamp\":\"%s\"}\n\n",
                        stockPrice.getSymbol(),
                        stockPrice.getPrice(),
                        stockPrice.getTimestamp()));
    }

    /**
     * GET /sse/chat/global - Stream global chat messages
     * Demonstrates SSE for real-time chat
     */
    @GetMapping(value = "/chat/global", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamGlobalChat() {
        return chatService.getGlobalMessageStream()
                .map(message -> String.format(
                        "event: chat-message\ndata: {\"id\":\"%s\",\"type\":\"%s\",\"username\":\"%s\",\"content\":\"%s\",\"timestamp\":\"%s\"}\n\n",
                        message.getId(),
                        message.getType(),
                        message.getUsername(),
                        message.getContent(),
                        message.getTimestamp()));
    }

    /**
     * GET /sse/chat/room/{roomId} - Stream messages from a specific chat room
     * Demonstrates SSE for room-based chat
     */
    @GetMapping(value = "/chat/room/{roomId}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamRoomChat(@PathVariable String roomId) {
        return chatService.getRoomMessageStream(roomId)
                .map(message -> String.format(
                        "event: room-message\ndata: {\"id\":\"%s\",\"type\":\"%s\",\"username\":\"%s\",\"content\":\"%s\",\"roomId\":\"%s\",\"timestamp\":\"%s\"}\n\n",
                        message.getId(),
                        message.getType(),
                        message.getUsername(),
                        message.getContent(),
                        roomId,
                        message.getTimestamp()));
    }

    /**
     * GET /sse/numbers - Stream incrementing numbers (simple demo)
     * Demonstrates basic SSE streaming pattern
     */
    @GetMapping(value = "/numbers", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamNumbers() {
        return Flux.interval(Duration.ofSeconds(1))
                .map(i -> String.format(
                        "event: number\ndata: {\"number\":%d,\"timestamp\":\"%s\"}\n\n",
                        i + 1,
                        LocalDateTime.now()));
    }

    /**
     * GET /sse/time - Stream current time every second
     * Demonstrates SSE for time-based data
     */
    @GetMapping(value = "/time", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamTime() {
        return Flux.interval(Duration.ofSeconds(1))
                .map(tick -> String.format(
                        "event: time\ndata: {\"timestamp\":\"%s\",\"unix\":%d}\n\n",
                        LocalDateTime.now(),
                        System.currentTimeMillis()));
    }

    /**
     * GET /sse/notifications - Stream simulated notifications
     * Demonstrates SSE for user notifications
     */
    @GetMapping(value = "/notifications", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamNotifications() {
        return Flux.interval(Duration.ofSeconds(5))
                .map(tick -> {
                    String[] notifications = {
                            "New message received",
                            "System maintenance scheduled",
                            "Payment processed successfully",
                            "Account balance updated",
                            "New friend request"
                    };
                    String notification = notifications[(int)(tick % notifications.length)];
                    return String.format(
                            "event: notification\ndata: {\"message\":\"%s\",\"id\":\"%d\",\"timestamp\":\"%s\"}\n\n",
                            notification,
                            tick + 1,
                            LocalDateTime.now());
                });
    }

    /**
     * GET /sse/heartbeat - Simple heartbeat stream for connection monitoring
     * Demonstrates SSE for connection health monitoring
     */
    @GetMapping(value = "/heartbeat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamHeartbeat() {
        return Flux.interval(Duration.ofSeconds(30))
                .map(tick -> String.format(
                        "event: heartbeat\ndata: {\"status\":\"alive\",\"timestamp\":\"%s\",\"count\":%d}\n\n",
                        LocalDateTime.now(),
                        tick + 1));
    }

    /**
     * GET /sse/combined - Stream multiple types of data
     * Demonstrates SSE for complex data aggregation
     */
    @GetMapping(value = "/combined", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamCombinedData() {
        Flux<String> stockStream = stockPriceService.getAllStockPrices()
                .map(stockPrice -> String.format(
                        "event: stock\ndata: {\"type\":\"stock\",\"symbol\":\"%s\",\"price\":%s}\n\n",
                        stockPrice.getSymbol(),
                        stockPrice.getPrice()));

        Flux<String> timeStream = Flux.interval(Duration.ofSeconds(10))
                .map(tick -> String.format(
                        "event: time\ndata: {\"type\":\"time\",\"timestamp\":\"%s\"}\n\n",
                        LocalDateTime.now()));

        Flux<String> numberStream = Flux.interval(Duration.ofSeconds(3))
                .map(tick -> String.format(
                        "event: number\ndata: {\"type\":\"number\",\"value\":%d}\n\n",
                        tick + 1));

        return Flux.merge(stockStream, timeStream, numberStream);
    }
}
