package com.example.reactivewebfluxdemo.exception;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.support.WebExchangeBindException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

/**
 * Global exception handler for Spring WebFlux applications.
 *
 * This handler demonstrates:
 * - Global error handling with @ControllerAdvice
 * - Reactive error responses
 * - Custom exception handling
 * - Validation error handling
 * - Different error response formats
 */
@Slf4j
@ControllerAdvice
public class GlobalExceptionHandler {

    /**
     * Handle validation errors from request body validation.
     * Demonstrates handling WebExchangeBindException in reactive context.
     */
    @ExceptionHandler(WebExchangeBindException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleValidationErrors(WebExchangeBindException ex, ServerWebExchange exchange) {
        log.warn("Validation error in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        Map<String, String> fieldErrors = new HashMap<>();
        for (FieldError error : ex.getBindingResult().getFieldErrors()) {
            fieldErrors.put(error.getField(), error.getDefaultMessage());
        }

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "VALIDATION_ERROR",
                "Request validation failed",
                fieldErrors,
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.badRequest().body(errorResponse));
    }

    /**
     * Handle custom business logic exceptions.
     * Demonstrates handling custom exceptions in reactive context.
     */
    @ExceptionHandler(BusinessException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleBusinessException(BusinessException ex, ServerWebExchange exchange) {
        log.warn("Business exception in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        HttpStatus status = ex.getErrorCode() != null ? ex.getErrorCode() : HttpStatus.BAD_REQUEST;

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                ex.getErrorType(),
                ex.getMessage(),
                null,
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.status(status).body(errorResponse));
    }

    /**
     * Handle resource not found exceptions.
     * Demonstrates specific exception handling for common scenarios.
     */
    @ExceptionHandler(ResourceNotFoundException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleResourceNotFound(ResourceNotFoundException ex, ServerWebExchange exchange) {
        log.warn("Resource not found in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "RESOURCE_NOT_FOUND",
                ex.getMessage(),
                null,
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.status(HttpStatus.NOT_FOUND).body(errorResponse));
    }

    /**
     * Handle illegal argument exceptions.
     * Demonstrates handling standard Java exceptions in reactive context.
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleIllegalArgument(IllegalArgumentException ex, ServerWebExchange exchange) {
        log.warn("Illegal argument in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "ILLEGAL_ARGUMENT",
                ex.getMessage(),
                null,
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.badRequest().body(errorResponse));
    }

    /**
     * Handle database-related exceptions.
     * Demonstrates handling reactive database exceptions.
     */
    @ExceptionHandler(DatabaseException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleDatabaseException(DatabaseException ex, ServerWebExchange exchange) {
        log.error("Database error in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "DATABASE_ERROR",
                "Database operation failed",
                Map.of("details", ex.getMessage()),
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse));
    }

    /**
     * Handle external service exceptions.
     * Demonstrates handling WebClient and external API errors.
     */
    @ExceptionHandler(ExternalServiceException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleExternalServiceException(ExternalServiceException ex, ServerWebExchange exchange) {
        log.error("External service error in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "EXTERNAL_SERVICE_ERROR",
                "External service call failed",
                Map.of("service", ex.getServiceName(), "details", ex.getMessage()),
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(errorResponse));
    }

    /**
     * Handle authentication/authorization exceptions.
     * Demonstrates security-related exception handling.
     */
    @ExceptionHandler(SecurityException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleSecurityException(SecurityException ex, ServerWebExchange exchange) {
        log.warn("Security exception in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "SECURITY_ERROR",
                ex.getMessage(),
                null,
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(errorResponse));
    }

    /**
     * Handle generic exceptions (fallback handler).
     * Demonstrates catch-all exception handling in reactive context.
     */
    @ExceptionHandler(Exception.class)
    public Mono<ResponseEntity<ErrorResponse>> handleGenericException(Exception ex, ServerWebExchange exchange) {
        log.error("Unexpected error in request {}: {}", exchange.getRequest().getPath(), ex.getMessage(), ex);

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "INTERNAL_SERVER_ERROR",
                "An unexpected error occurred",
                Map.of("errorId", java.util.UUID.randomUUID().toString()),
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse));
    }

    /**
     * Handle rate limiting exceptions.
     * Demonstrates handling rate limiting in reactive applications.
     */
    @ExceptionHandler(RateLimitException.class)
    public Mono<ResponseEntity<ErrorResponse>> handleRateLimitException(RateLimitException ex, ServerWebExchange exchange) {
        log.warn("Rate limit exceeded in request {}: {}", exchange.getRequest().getPath(), ex.getMessage());

        ErrorResponse errorResponse = new ErrorResponse(
                LocalDateTime.now(),
                "RATE_LIMIT_EXCEEDED",
                ex.getMessage(),
                Map.of("retryAfter", String.valueOf(ex.getRetryAfterSeconds())),
                exchange.getRequest().getPath().value()
        );

        return Mono.just(ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header("Retry-After", String.valueOf(ex.getRetryAfterSeconds()))
                .body(errorResponse));
    }

    /**
     * DTO for error responses.
     * Demonstrates structured error response format.
     */
    public static class ErrorResponse {
        private final LocalDateTime timestamp;
        private final String error;
        private final String message;
        private final Map<String, String> details;
        private final String path;

        public ErrorResponse(LocalDateTime timestamp, String error, String message,
                           Map<String, String> details, String path) {
            this.timestamp = timestamp;
            this.error = error;
            this.message = message;
            this.details = details != null ? details : new HashMap<>();
            this.path = path;
        }

        // Getters
        public LocalDateTime getTimestamp() { return timestamp; }
        public String getError() { return error; }
        public String getMessage() { return message; }
        public Map<String, String> getDetails() { return details; }
        public String getPath() { return path; }
    }
}
