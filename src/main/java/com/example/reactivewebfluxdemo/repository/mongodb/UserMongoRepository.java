package com.example.reactivewebfluxdemo.repository.mongodb;

import com.example.reactivewebfluxdemo.model.User;
import com.example.reactivewebfluxdemo.model.UserStatus;
import org.springframework.data.mongodb.repository.Query;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

/**
 * Reactive MongoDB Repository demonstrating reactive NoSQL database access.
 *
 * This repository shows:
 * - ReactiveMongoRepository usage
 * - MongoDB-specific query syntax
 * - Document-based operations
 * - Aggregation pipelines
 * - Text search capabilities
 */
@Repository
public interface UserMongoRepository extends ReactiveMongoRepository<User, String> {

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
     * Find users by first name (reactive)
     */
    Flux<User> findByFirstName(String firstName);

    /**
     * Find users by status and creation date range (reactive)
     */
    Flux<User> findByStatusAndCreatedAtBetween(UserStatus status, LocalDateTime startDate, LocalDateTime endDate);

    /**
     * Count users by status (reactive)
     */
    Mono<Long> countByStatus(UserStatus status);

    /**
     * Check if user exists by username (reactive)
     */
    Mono<Boolean> existsByUsername(String username);

    /**
     * MongoDB query with regex for flexible search (reactive)
     */
    @Query("{ 'firstName' : { $regex: ?0, $options: 'i' } }")
    Flux<User> findByFirstNameRegex(String regex);

    /**
     * MongoDB query with multiple conditions (reactive)
     */
    @Query("{ $and: [ { 'status': ?0 }, { 'createdAt': { $gte: ?1 } } ] }")
    Flux<User> findActiveUsersCreatedAfter(UserStatus status, LocalDateTime createdAt);

    /**
     * MongoDB aggregation query - users with their activity count (reactive)
     */
    @Query(value = "{}", fields = "{ 'username': 1, 'firstName': 1, 'lastName': 1, 'status': 1 }")
    Flux<User> findUserSummaries();

    /**
     * Text search in MongoDB (reactive)
     * Note: Requires text index on relevant fields
     */
    @Query("{ $text: { $search: ?0 } }")
    Flux<User> findByTextSearch(String searchText);

    /**
     * MongoDB geospatial query example (reactive)
     * (Would require location field in User document)
     */
    // @Query("{ 'location': { $near: { $geometry: { type: 'Point', coordinates: ?0 }, $maxDistance: ?1 } } }")
    // Flux<User> findUsersNearLocation(double[] coordinates, double maxDistance);

    /**
     * Find users with pagination (reactive)
     */
    Flux<User> findAllByOrderByCreatedAtDesc();

    /**
     * Complex MongoDB query with projection (reactive)
     */
    @Query(value = "{ 'status': ?0 }", fields = "{ 'username': 1, 'email': 1, 'createdAt': 1 }")
    Flux<UserProjection> findUserProjectionsByStatus(UserStatus status);

    /**
     * Update user status using MongoDB update operations (reactive)
     */
    @Query("{ 'username': ?0 }")
    @org.springframework.data.mongodb.repository.Update("{ '$set': { 'status': ?1, 'updatedAt': ?2 } }")
    Mono<Void> updateUserStatus(String username, UserStatus status, LocalDateTime updatedAt);

    /**
     * Delete users by status (reactive)
     */
    Mono<Void> deleteByStatus(UserStatus status);

    /**
     * Custom method to demonstrate streaming with MongoDB (reactive)
     */
    default Flux<User> streamAllUsers() {
        return findAll();
    }

    /**
     * Interface for MongoDB projections
     */
    interface UserProjection {
        String getUsername();
        String getEmail();
        LocalDateTime getCreatedAt();
    }
}
