package com.example.reactivewebfluxdemo.repository.r2dbc;

import com.example.reactivewebfluxdemo.model.User;
import com.example.reactivewebfluxdemo.model.UserStatus;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.r2dbc.repository.R2dbcRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

/**
 * R2DBC Repository for PostgreSQL demonstrating reactive database access.
 *
 * This repository shows:
 * - ReactiveCrudRepository usage
 * - Custom query methods
 * - Streaming queries
 * - Transaction support
 * - R2DBC-specific operations
 */
@Repository
public interface UserR2dbcRepository extends R2dbcRepository<User, Long> {

    /**
     * Find user by username (reactive)
     */
    Mono<User> findByUsername(String username);

    /**
     * Find user by email (reactive)
     */
    Mono<User> findByEmail(String email);

    /**
     * Find users by status (reactive)
     */
    Flux<User> findByStatus(UserStatus status);

    /**
     * Find users by first name or last name (reactive)
     */
    Flux<User> findByFirstNameOrLastName(String firstName, String lastName);

    /**
     * Find active users created after a specific date (reactive)
     */
    Flux<User> findByStatusAndCreatedAtAfter(UserStatus status, LocalDateTime createdAt);

    /**
     * Count users by status (reactive)
     */
    Mono<Long> countByStatus(UserStatus status);

    /**
     * Check if user exists by username (reactive)
     */
    Mono<Boolean> existsByUsername(String username);

    /**
     * Custom query to find users with email domain (reactive)
     */
    @Query("SELECT * FROM users WHERE email LIKE :domain")
    Flux<User> findByEmailDomain(String domain);

    /**
     * Custom query with JOIN example (if we had related tables)
     */
    @Query("SELECT u.* FROM users u WHERE u.status = :status ORDER BY u.created_at DESC")
    Flux<User> findActiveUsersOrderedByCreation(UserStatus status);

    /**
     * Streaming query for large datasets (reactive streaming)
     * This demonstrates how to handle large result sets efficiently
     */
    @Query("SELECT * FROM users ORDER BY id")
    Flux<User> streamAllUsers();

    /**
     * Custom query with pagination (reactive pagination)
     */
    @Query("SELECT * FROM users ORDER BY id LIMIT :limit OFFSET :offset")
    Flux<User> findUsersWithPagination(int limit, int offset);

    /**
     * Complex query demonstrating multiple conditions
     */
    @Query("SELECT * FROM users WHERE (first_name ILIKE :search OR last_name ILIKE :search OR username ILIKE :search) AND status = :status")
    Flux<User> searchUsers(String search, UserStatus status);

    /**
     * Update user status (reactive update)
     */
    @Query("UPDATE users SET status = :status, updated_at = :updatedAt WHERE id = :id")
    Mono<Void> updateUserStatus(Long id, UserStatus status, LocalDateTime updatedAt);

    /**
     * Delete users by status (reactive delete)
     */
    @Query("DELETE FROM users WHERE status = :status")
    Mono<Void> deleteByStatus(UserStatus status);
}
