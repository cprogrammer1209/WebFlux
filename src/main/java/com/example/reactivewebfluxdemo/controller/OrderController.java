package com.example.reactivewebfluxdemo.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import javax.validation.Valid;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Annotated REST Controller demonstrating Spring WebFlux concepts.
 *
 * This controller shows:
 * - CRUD operations with reactive types
 * - Request mapping and parameter handling
 * - Response entity handling
 * - Content negotiation
 * - Exception handling
 */
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    // In-memory storage for demo purposes (in real app, use reactive repository)
    private final List<Order> orders = List.of(
            new Order("1", "user1", "Laptop", BigDecimal.valueOf(1200.00), "PENDING", LocalDateTime.now()),
            new Order("2", "user2", "Phone", BigDecimal.valueOf(800.00), "COMPLETED", LocalDateTime.now()),
            new Order("3", "user1", "Headphones", BigDecimal.valueOf(150.00), "SHIPPED", LocalDateTime.now())
    );

    /**
     * GET /orders - Returns all orders as Flux
     * Demonstrates Flux response for multiple items
     */
    @GetMapping
    public Flux<Order> getAllOrders() {
        return Flux.fromIterable(orders)
                .doOnNext(order -> System.out.println("Processing order: " + order.getId()));
    }

    /**
     * GET /orders/{id} - Returns a single order by ID
     * Demonstrates Mono response for single item
     */
    @GetMapping("/{id}")
    public Mono<ResponseEntity<Order>> getOrderById(@PathVariable String id) {
        return Flux.fromIterable(orders)
                .filter(order -> order.getId().equals(id))
                .next() // Convert Flux to Mono (0 or 1 item)
                .map(order -> ResponseEntity.ok(order))
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    /**
     * GET /orders/user/{userId} - Returns orders for a specific user
     * Demonstrates path variables and filtering
     */
    @GetMapping("/user/{userId}")
    public Flux<Order> getOrdersByUser(@PathVariable String userId) {
        return Flux.fromIterable(orders)
                .filter(order -> order.getUserId().equals(userId))
                .doOnNext(order -> System.out.println("Found order for user " + userId + ": " + order.getId()));
    }

    /**
     * GET /orders/status/{status} - Returns orders by status
     * Demonstrates enum handling and query parameters
     */
    @GetMapping("/status/{status}")
    public Flux<Order> getOrdersByStatus(@PathVariable OrderStatus status) {
        return Flux.fromIterable(orders)
                .filter(order -> order.getStatus() == status);
    }

    /**
     * POST /orders - Creates a new order
     * Demonstrates request body handling and validation
     */
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<Order> createOrder(@RequestBody @Valid CreateOrderRequest request) {
        Order newOrder = new Order(
                String.valueOf(System.currentTimeMillis()), // Simple ID generation
                request.getUserId(),
                request.getProductName(),
                request.getPrice(),
                OrderStatus.PENDING,
                LocalDateTime.now()
        );

        // In real app, save to database
        orders.add(newOrder);

        return Mono.just(newOrder)
                .doOnNext(order -> System.out.println("Created new order: " + order.getId()));
    }

    /**
     * PUT /orders/{id} - Updates an existing order
     * Demonstrates PUT operations and conditional responses
     */
    @PutMapping("/{id}")
    public Mono<ResponseEntity<Order>> updateOrder(@PathVariable String id, @RequestBody @Valid UpdateOrderRequest request) {
        return Flux.fromIterable(orders)
                .filter(order -> order.getId().equals(id))
                .next()
                .flatMap(existingOrder -> {
                    existingOrder.setStatus(request.getStatus());
                    return Mono.just(existingOrder);
                })
                .map(updatedOrder -> ResponseEntity.ok(updatedOrder))
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    /**
     * DELETE /orders/{id} - Deletes an order
     * Demonstrates DELETE operations
     */
    @DeleteMapping("/{id}")
    public Mono<ResponseEntity<Void>> deleteOrder(@PathVariable String id) {
        return Flux.fromIterable(orders)
                .filter(order -> order.getId().equals(id))
                .next()
                .flatMap(order -> {
                    orders.remove(order);
                    return Mono.just(ResponseEntity.noContent().<Void>build());
                })
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    /**
     * GET /orders/stream - Streaming orders using Server-Sent Events
     * Demonstrates streaming responses for real-time updates
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Order> streamOrders() {
        return Flux.fromIterable(orders)
                .delayElements(java.time.Duration.ofSeconds(1))
                .doOnNext(order -> System.out.println("Streaming order: " + order.getId()));
    }

    /**
     * GET /orders/search - Search orders with query parameters
     * Demonstrates query parameter handling
     */
    @GetMapping("/search")
    public Flux<Order> searchOrders(
            @RequestParam(required = false) String userId,
            @RequestParam(required = false) OrderStatus status,
            @RequestParam(required = false) BigDecimal minPrice) {

        return Flux.fromIterable(orders)
                .filter(order -> userId == null || order.getUserId().equals(userId))
                .filter(order -> status == null || order.getStatus() == status)
                .filter(order -> minPrice == null || order.getPrice().compareTo(minPrice) >= 0);
    }

    /**
     * GET /orders/stats - Returns order statistics
     * Demonstrates complex data aggregation with reactive streams
     */
    @GetMapping("/stats")
    public Mono<OrderStats> getOrderStats() {
        return Flux.fromIterable(orders)
                .collect(() -> new OrderStats(0, BigDecimal.ZERO, 0),
                        (stats, order) -> {
                            stats.setTotalOrders(stats.getTotalOrders() + 1);
                            stats.setTotalRevenue(stats.getTotalRevenue().add(order.getPrice()));
                            if (order.getStatus() == OrderStatus.COMPLETED) {
                                stats.setCompletedOrders(stats.getCompletedOrders() + 1);
                            }
                        });
    }

    // DTO classes
    public static class CreateOrderRequest {
        private String userId;
        private String productName;
        private BigDecimal price;

        // Getters and setters
        public String getUserId() { return userId; }
        public void setUserId(String userId) { this.userId = userId; }
        public String getProductName() { return productName; }
        public void setProductName(String productName) { this.productName = productName; }
        public BigDecimal getPrice() { return price; }
        public void setPrice(BigDecimal price) { this.price = price; }
    }

    public static class UpdateOrderRequest {
        private OrderStatus status;

        public OrderStatus getStatus() { return status; }
        public void setStatus(OrderStatus status) { this.status = status; }
    }

    public static class OrderStats {
        private int totalOrders;
        private BigDecimal totalRevenue;
        private int completedOrders;

        public OrderStats(int totalOrders, BigDecimal totalRevenue, int completedOrders) {
            this.totalOrders = totalOrders;
            this.totalRevenue = totalRevenue;
            this.completedOrders = completedOrders;
        }

        // Getters and setters
        public int getTotalOrders() { return totalOrders; }
        public void setTotalOrders(int totalOrders) { this.totalOrders = totalOrders; }
        public BigDecimal getTotalRevenue() { return totalRevenue; }
        public void setTotalRevenue(BigDecimal totalRevenue) { this.totalRevenue = totalRevenue; }
        public int getCompletedOrders() { return completedOrders; }
        public void setCompletedOrders(int completedOrders) { this.completedOrders = completedOrders; }
    }
}
