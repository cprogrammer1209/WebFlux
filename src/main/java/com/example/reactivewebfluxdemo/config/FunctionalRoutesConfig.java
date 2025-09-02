package com.example.reactivewebfluxdemo.config;

import com.example.reactivewebfluxdemo.model.Order;
import com.example.reactivewebfluxdemo.model.OrderStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Configuration class demonstrating functional endpoints in Spring WebFlux.
 *
 * This approach uses RouterFunction and HandlerFunction instead of annotated controllers.
 * Benefits:
 * - Functional programming style
 * - More explicit routing
 * - Better composability
 * - Easier testing
 */
@Configuration
@RequiredArgsConstructor
public class FunctionalRoutesConfig {

    // Sample data (in real app, use reactive repository)
    private final List<Order> orders = List.of(
            new Order("1", "user1", "Laptop", BigDecimal.valueOf(1200.00), OrderStatus.PENDING, LocalDateTime.now()),
            new Order("2", "user2", "Phone", BigDecimal.valueOf(800.00), OrderStatus.COMPLETED, LocalDateTime.now()),
            new Order("3", "user1", "Headphones", BigDecimal.valueOf(150.00), OrderStatus.SHIPPED, LocalDateTime.now())
    );

    /**
     * Defines functional routes for product-related endpoints.
     * Demonstrates RouterFunction composition and functional routing.
     */
    @Bean
    public RouterFunction<ServerResponse> productRoutes() {
        return RouterFunctions.route()
                .GET("/functional/products", this::getAllProducts)
                .GET("/functional/products/{id}", this::getProductById)
                .GET("/functional/products/category/{category}", this::getProductsByCategory)
                .GET("/functional/products/stream", this::streamProducts)
                .POST("/functional/products", this::createProduct)
                .PUT("/functional/products/{id}", this::updateProduct)
                .DELETE("/functional/products/{id}", this::deleteProduct)
                .build();
    }

    /**
     * Handler for GET /functional/products - Returns all products
     */
    private Mono<ServerResponse> getAllProducts(ServerRequest request) {
        return Flux.fromIterable(getSampleProducts())
                .collectList()
                .flatMap(products -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(products));
    }

    /**
     * Handler for GET /functional/products/{id} - Returns product by ID
     */
    private Mono<ServerResponse> getProductById(ServerRequest request) {
        String productId = request.pathVariable("id");

        return Flux.fromIterable(getSampleProducts())
                .filter(product -> product.getId().equals(productId))
                .next()
                .flatMap(product -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(product))
                .switchIfEmpty(ServerResponse.notFound().build());
    }

    /**
     * Handler for GET /functional/products/category/{category} - Returns products by category
     */
    private Mono<ServerResponse> getProductsByCategory(ServerRequest request) {
        String category = request.pathVariable("category");

        return Flux.fromIterable(getSampleProducts())
                .filter(product -> product.getCategory().equalsIgnoreCase(category))
                .collectList()
                .flatMap(products -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(products));
    }

    /**
     * Handler for GET /functional/products/stream - Streaming products with SSE
     */
    private Mono<ServerResponse> streamProducts(ServerRequest request) {
        return ServerResponse.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .body(Flux.fromIterable(getSampleProducts())
                        .delayElements(java.time.Duration.ofSeconds(1)), Product.class);
    }

    /**
     * Handler for POST /functional/products - Creates a new product
     */
    private Mono<ServerResponse> createProduct(ServerRequest request) {
        return request.bodyToMono(CreateProductRequest.class)
                .map(req -> new Product(
                        String.valueOf(System.currentTimeMillis()),
                        req.getName(),
                        req.getDescription(),
                        req.getPrice(),
                        req.getCategory()))
                .flatMap(product -> ServerResponse.status(201)
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(product));
    }

    /**
     * Handler for PUT /functional/products/{id} - Updates a product
     */
    private Mono<ServerResponse> updateProduct(ServerRequest request) {
        String productId = request.pathVariable("id");

        return request.bodyToMono(UpdateProductRequest.class)
                .flatMap(updateReq -> Flux.fromIterable(getSampleProducts())
                        .filter(product -> product.getId().equals(productId))
                        .next()
                        .flatMap(existingProduct -> {
                            existingProduct.setName(updateReq.getName());
                            existingProduct.setPrice(updateReq.getPrice());
                            return ServerResponse.ok()
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .bodyValue(existingProduct);
                        }))
                .switchIfEmpty(ServerResponse.notFound().build());
    }

    /**
     * Handler for DELETE /functional/products/{id} - Deletes a product
     */
    private Mono<ServerResponse> deleteProduct(ServerRequest request) {
        String productId = request.pathVariable("id");

        return Flux.fromIterable(getSampleProducts())
                .filter(product -> product.getId().equals(productId))
                .next()
                .flatMap(product -> ServerResponse.noContent().build())
                .switchIfEmpty(ServerResponse.notFound().build());
    }

    /**
     * Sample products data for demonstration
     */
    private List<Product> getSampleProducts() {
        return List.of(
                new Product("1", "Laptop", "High-performance laptop", BigDecimal.valueOf(1200.00), "Electronics"),
                new Product("2", "Phone", "Smartphone with latest features", BigDecimal.valueOf(800.00), "Electronics"),
                new Product("3", "Book", "Programming guide", BigDecimal.valueOf(50.00), "Books"),
                new Product("4", "Headphones", "Wireless headphones", BigDecimal.valueOf(150.00), "Electronics")
        );
    }

    // DTO classes for functional endpoints
    public static class Product {
        private String id;
        private String name;
        private String description;
        private BigDecimal price;
        private String category;

        public Product(String id, String name, String description, BigDecimal price, String category) {
            this.id = id;
            this.name = name;
            this.description = description;
            this.price = price;
            this.category = category;
        }

        // Getters and setters
        public String getId() { return id; }
        public void setId(String id) { this.id = id; }
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public String getDescription() { return description; }
        public void setDescription(String description) { this.description = description; }
        public BigDecimal getPrice() { return price; }
        public void setPrice(BigDecimal price) { this.price = price; }
        public String getCategory() { return category; }
        public void setCategory(String category) { this.category = category; }
    }

    public static class CreateProductRequest {
        private String name;
        private String description;
        private BigDecimal price;
        private String category;

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public String getDescription() { return description; }
        public void setDescription(String description) { this.description = description; }
        public BigDecimal getPrice() { return price; }
        public void setPrice(BigDecimal price) { this.price = price; }
        public String getCategory() { return category; }
        public void setCategory(String category) { this.category = category; }
    }

    public static class UpdateProductRequest {
        private String name;
        private BigDecimal price;

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public BigDecimal getPrice() { return price; }
        public void setPrice(BigDecimal price) { this.price = price; }
    }
}
