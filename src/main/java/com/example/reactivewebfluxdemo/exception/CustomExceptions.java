package com.example.reactivewebfluxdemo.exception;

import org.springframework.http.HttpStatus;

/**
 * Custom exception classes for the reactive application.
 *
 * These exceptions demonstrate:
 * - Custom exception hierarchy
 * - Error codes and types
 * - Structured error information
 * - Exception usage in reactive streams
 */

/**
 * Base exception for business logic errors.
 * Demonstrates custom exception with error types and HTTP status codes.
 */
public class BusinessException extends RuntimeException {
    private final String errorType;
    private final HttpStatus errorCode;

    public BusinessException(String message) {
        super(message);
        this.errorType = "BUSINESS_ERROR";
        this.errorCode = HttpStatus.BAD_REQUEST;
    }

    public BusinessException(String message, String errorType) {
        super(message);
        this.errorType = errorType;
        this.errorCode = HttpStatus.BAD_REQUEST;
    }

    public BusinessException(String message, String errorType, HttpStatus errorCode) {
        super(message);
        this.errorType = errorType;
        this.errorCode = errorCode;
    }

    public String getErrorType() {
        return errorType;
    }

    public HttpStatus getErrorCode() {
        return errorCode;
    }
}

/**
 * Exception for resource not found scenarios.
 * Demonstrates specific exception for common error cases.
 */
public class ResourceNotFoundException extends BusinessException {
    public ResourceNotFoundException(String resourceType, Object resourceId) {
        super(resourceType + " not found with id: " + resourceId, "RESOURCE_NOT_FOUND", HttpStatus.NOT_FOUND);
    }

    public ResourceNotFoundException(String message) {
        super(message, "RESOURCE_NOT_FOUND", HttpStatus.NOT_FOUND);
    }
}

/**
 * Exception for database-related errors.
 * Demonstrates exception for reactive database operations.
 */
public class DatabaseException extends RuntimeException {
    private final String operation;

    public DatabaseException(String message) {
        super(message);
        this.operation = "UNKNOWN";
    }

    public DatabaseException(String message, String operation) {
        super(message);
        this.operation = operation;
    }

    public DatabaseException(String message, Throwable cause) {
        super(message, cause);
        this.operation = "UNKNOWN";
    }

    public DatabaseException(String message, String operation, Throwable cause) {
        super(message, cause);
        this.operation = operation;
    }

    public String getOperation() {
        return operation;
    }
}

/**
 * Exception for external service call failures.
 * Demonstrates exception for WebClient and external API errors.
 */
public class ExternalServiceException extends RuntimeException {
    private final String serviceName;
    private final int statusCode;

    public ExternalServiceException(String message, String serviceName) {
        super(message);
        this.serviceName = serviceName;
        this.statusCode = 0;
    }

    public ExternalServiceException(String message, String serviceName, int statusCode) {
        super(message);
        this.serviceName = serviceName;
        this.statusCode = statusCode;
    }

    public ExternalServiceException(String message, String serviceName, Throwable cause) {
        super(message, cause);
        this.serviceName = serviceName;
        this.statusCode = 0;
    }

    public String getServiceName() {
        return serviceName;
    }

    public int getStatusCode() {
        return statusCode;
    }
}

/**
 * Exception for rate limiting scenarios.
 * Demonstrates exception for rate limiting in reactive applications.
 */
public class RateLimitException extends BusinessException {
    private final int retryAfterSeconds;

    public RateLimitException(String message) {
        super(message, "RATE_LIMIT_EXCEEDED", HttpStatus.TOO_MANY_REQUESTS);
        this.retryAfterSeconds = 60; // Default 1 minute
    }

    public RateLimitException(String message, int retryAfterSeconds) {
        super(message, "RATE_LIMIT_EXCEEDED", HttpStatus.TOO_MANY_REQUESTS);
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public int getRetryAfterSeconds() {
        return retryAfterSeconds;
    }
}

/**
 * Exception for authentication and authorization failures.
 * Demonstrates security-related exceptions.
 */
public class SecurityException extends BusinessException {
    public SecurityException(String message) {
        super(message, "SECURITY_ERROR", HttpStatus.UNAUTHORIZED);
    }

    public SecurityException(String message, HttpStatus status) {
        super(message, "SECURITY_ERROR", status);
    }
}

/**
 * Exception for validation errors.
 * Demonstrates structured validation exception handling.
 */
public class ValidationException extends BusinessException {
    private final java.util.Map<String, String> fieldErrors;

    public ValidationException(String message) {
        super(message, "VALIDATION_ERROR", HttpStatus.BAD_REQUEST);
        this.fieldErrors = new java.util.HashMap<>();
    }

    public ValidationException(String message, java.util.Map<String, String> fieldErrors) {
        super(message, "VALIDATION_ERROR", HttpStatus.BAD_REQUEST);
        this.fieldErrors = fieldErrors != null ? fieldErrors : new java.util.HashMap<>();
    }

    public java.util.Map<String, String> getFieldErrors() {
        return fieldErrors;
    }
}
