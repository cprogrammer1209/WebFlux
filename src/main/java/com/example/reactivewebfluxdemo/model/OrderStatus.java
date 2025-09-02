package com.example.reactivewebfluxdemo.model;

/**
 * Enum representing the status of an order.
 * Demonstrates enum usage in reactive streams.
 */
public enum OrderStatus {
    PENDING("Order placed, awaiting processing"),
    PROCESSING("Order is being processed"),
    SHIPPED("Order has been shipped"),
    COMPLETED("Order completed successfully"),
    CANCELLED("Order has been cancelled");

    private final String description;

    OrderStatus(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
