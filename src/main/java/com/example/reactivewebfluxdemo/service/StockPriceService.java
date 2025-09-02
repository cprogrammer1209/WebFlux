package com.example.reactivewebfluxdemo.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Service for generating and streaming stock price data.
 * Used to demonstrate real-time reactive streaming with SSE and WebSocket.
 *
 * This service shows:
 * - Generating continuous data streams
 * - Simulating real-time stock price updates
 * - Managing multiple stock symbols
 * - Reactive data generation patterns
 */
@Slf4j
@Service
public class StockPriceService {

    private final Random random = new Random();
    private final ConcurrentHashMap<String, BigDecimal> stockPrices = new ConcurrentHashMap<>();

    // Initialize with some sample stocks
    private final List<String> stockSymbols = List.of("AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "META", "NVDA", "NFLX");

    public StockPriceService() {
        // Initialize with base prices
        stockSymbols.forEach(symbol -> {
            BigDecimal basePrice = BigDecimal.valueOf(100 + random.nextDouble() * 900);
            stockPrices.put(symbol, basePrice.setScale(2, RoundingMode.HALF_UP));
        });
    }

    /**
     * Generate a continuous stream of stock price updates for all symbols.
     * This creates a Flux that emits stock updates every 2 seconds.
     */
    public Flux<StockPrice> getAllStockPrices() {
        return Flux.interval(Duration.ofSeconds(2))
                .flatMap(tick -> Flux.fromIterable(stockSymbols)
                        .map(this::generateStockUpdate)
                        .doOnNext(update -> log.debug("Generated stock update: {}", update)))
                .doOnSubscribe(sub -> log.info("Client subscribed to all stock prices stream"))
                .doOnCancel(() -> log.info("Client unsubscribed from all stock prices stream"));
    }

    /**
     * Generate stock price updates for a specific symbol.
     * More frequent updates (every 1 second) for individual stocks.
     */
    public Flux<StockPrice> getStockPrice(String symbol) {
        if (!stockSymbols.contains(symbol)) {
            return Flux.error(new IllegalArgumentException("Unknown stock symbol: " + symbol));
        }

        return Flux.interval(Duration.ofSeconds(1))
                .map(tick -> generateStockUpdate(symbol))
                .doOnSubscribe(sub -> log.info("Client subscribed to {} stock price stream", symbol))
                .doOnCancel(() -> log.info("Client unsubscribed from {} stock price stream", symbol));
    }

    /**
     * Get current stock prices for multiple symbols.
     * Useful for initial data load.
     */
    public Flux<StockPrice> getCurrentStockPrices(List<String> symbols) {
        return Flux.fromIterable(symbols)
                .filter(stockSymbols::contains)
                .map(symbol -> {
                    BigDecimal currentPrice = stockPrices.get(symbol);
                    return new StockPrice(symbol, currentPrice, LocalDateTime.now(), BigDecimal.ZERO);
                });
    }

    /**
     * Generate a realistic stock price update with random fluctuations.
     */
    private StockPrice generateStockUpdate(String symbol) {
        BigDecimal currentPrice = stockPrices.get(symbol);
        BigDecimal changePercent = BigDecimal.valueOf((random.nextDouble() - 0.5) * 0.04); // ±2% change
        BigDecimal newPrice = currentPrice.add(currentPrice.multiply(changePercent));

        // Ensure price doesn't go below $1
        if (newPrice.compareTo(BigDecimal.ONE) < 0) {
            newPrice = BigDecimal.ONE;
        }

        newPrice = newPrice.setScale(2, RoundingMode.HALF_UP);
        BigDecimal priceChange = newPrice.subtract(currentPrice);

        // Update stored price
        stockPrices.put(symbol, newPrice);

        return new StockPrice(symbol, newPrice, LocalDateTime.now(), priceChange);
    }

    /**
     * Get all available stock symbols.
     */
    public List<String> getAvailableSymbols() {
        return stockSymbols;
    }

    /**
     * DTO for stock price data
     */
    public static class StockPrice {
        private final String symbol;
        private final BigDecimal price;
        private final LocalDateTime timestamp;
        private final BigDecimal change;

        public StockPrice(String symbol, BigDecimal price, LocalDateTime timestamp, BigDecimal change) {
            this.symbol = symbol;
            this.price = price;
            this.timestamp = timestamp;
            this.change = change;
        }

        public String getSymbol() { return symbol; }
        public BigDecimal getPrice() { return price; }
        public LocalDateTime getTimestamp() { return timestamp; }
        public BigDecimal getChange() { return change; }
        public boolean isPriceUp() { return change.compareTo(BigDecimal.ZERO) > 0; }
        public boolean isPriceDown() { return change.compareTo(BigDecimal.ZERO) < 0; }

        @Override
        public String toString() {
            return String.format("StockPrice{symbol='%s', price=%s, change=%s, timestamp=%s}",
                    symbol, price, change, timestamp);
        }
    }
}
