package com.example.reactivewebfluxdemo.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Order entity representing a purchase order.
 * Used to demonstrate reactive CRUD operations.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Order {
    private String id;
    private String userId;
    private String productName;
    private BigDecimal price;
    private OrderStatus status;
    private LocalDateTime createdAt;
}
