package com.example.reactivewebfluxdemo.model;

/**
 * Enum representing user account status.
 */
public enum UserStatus {
    ACTIVE("User account is active"),
    INACTIVE("User account is inactive"),
    SUSPENDED("User account is suspended"),
    PENDING("User account is pending activation");

    private final String description;

    UserStatus(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
