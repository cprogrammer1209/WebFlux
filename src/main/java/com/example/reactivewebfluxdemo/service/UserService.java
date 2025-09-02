package com.example.reactivewebfluxdemo.service;

import com.example.reactivewebfluxdemo.model.User;
import com.example.reactivewebfluxdemo.model.UserStatus;
import com.example.reactivewebfluxdemo.repository.mongodb.UserMongoRepository;
import com.example.reactivewebfluxdemo.repository.r2dbc.UserR2dbcRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

/**
 * Service demonstrating reactive database operations with both R2DBC and MongoDB.
 *
 * This service shows:
 * - Reactive CRUD operations
 * - Database-specific query optimization
 * - Transaction management in reactive context
 * - Error handling in reactive chains
 * - Database choice based on use case
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class UserService {

    private final UserR2dbcRepository userR2dbcRepository;
    private final UserMongoRepository userMongoRepository;

    /**
     * Create user in PostgreSQL using R2DBC
     * Good for: ACID transactions, complex relationships, structured data
     */
    @Transactional
    public Mono<User> createUserInPostgres(User user) {
        user.setCreatedAt(LocalDateTime.now());
        user.setUpdatedAt(LocalDateTime.now());

        return userR2dbcRepository.save(user)
                .doOnNext(savedUser -> log.info("Created user in PostgreSQL: {}", savedUser.getUsername()))
                .doOnError(error -> log.error("Error creating user in PostgreSQL: {}", error.getMessage()));
    }

    /**
     * Create user in MongoDB
     * Good for: Flexible schemas, document-based data, high write throughput
     */
    public Mono<User> createUserInMongo(User user) {
        user.setCreatedAt(LocalDateTime.now());
        user.setUpdatedAt(LocalDateTime.now());

        return userMongoRepository.save(user)
                .doOnNext(savedUser -> log.info("Created user in MongoDB: {}", savedUser.getUsername()))
                .doOnError(error -> log.error("Error creating user in MongoDB: {}", error.getMessage()));
    }

    /**
     * Find user by ID from PostgreSQL
     */
    public Mono<User> findUserByIdFromPostgres(Long id) {
        return userR2dbcRepository.findById(id)
                .doOnNext(user -> log.info("Found user in PostgreSQL: {}", user.getUsername()))
                .switchIfEmpty(Mono.error(new RuntimeException("User not found in PostgreSQL: " + id)));
    }

    /**
     * Find user by username from MongoDB
     */
    public Mono<User> findUserByUsernameFromMongo(String username) {
        return userMongoRepository.findByUsername(username)
                .doOnNext(user -> log.info("Found user in MongoDB: {}", user.getUsername()))
                .switchIfEmpty(Mono.error(new RuntimeException("User not found in MongoDB: " + username)));
    }

    /**
     * Get all users from PostgreSQL with streaming
     * Demonstrates efficient handling of large datasets
     */
    public Flux<User> getAllUsersFromPostgres() {
        return userR2dbcRepository.streamAllUsers()
                .doOnNext(user -> log.debug("Streaming user from PostgreSQL: {}", user.getUsername()))
                .doOnComplete(() -> log.info("Completed streaming all users from PostgreSQL"));
    }

    /**
     * Get all users from MongoDB
     */
    public Flux<User> getAllUsersFromMongo() {
        return userMongoRepository.findAll()
                .doOnNext(user -> log.debug("Retrieved user from MongoDB: {}", user.getUsername()))
                .doOnComplete(() -> log.info("Completed retrieving all users from MongoDB"));
    }

    /**
     * Search users in PostgreSQL with complex criteria
     */
    public Flux<User> searchUsersInPostgres(String searchTerm, UserStatus status) {
        return userR2dbcRepository.searchUsers(searchTerm, status)
                .doOnNext(user -> log.info("Found matching user in PostgreSQL: {}", user.getUsername()));
    }

    /**
     * Search users in MongoDB with regex
     */
    public Flux<User> searchUsersInMongo(String searchTerm) {
        return userMongoRepository.findByFirstNameRegex(searchTerm)
                .doOnNext(user -> log.info("Found matching user in MongoDB: {}", user.getUsername()));
    }

    /**
     * Update user in both databases (dual-write pattern)
     * Demonstrates consistency patterns across multiple databases
     */
    public Mono<User> updateUserInBothDatabases(Long postgresId, String mongoId, User updatedUser) {
        updatedUser.setUpdatedAt(LocalDateTime.now());

        // Update in PostgreSQL
        Mono<User> postgresUpdate = userR2dbcRepository.findById(postgresId)
                .flatMap(existingUser -> {
                    existingUser.setFirstName(updatedUser.getFirstName());
                    existingUser.setLastName(updatedUser.getLastName());
                    existingUser.setEmail(updatedUser.getEmail());
                    existingUser.setStatus(updatedUser.getStatus());
                    existingUser.setUpdatedAt(updatedUser.getUpdatedAt());
                    return userR2dbcRepository.save(existingUser);
                });

        // Update in MongoDB
        Mono<User> mongoUpdate = userMongoRepository.findById(mongoId)
                .flatMap(existingUser -> {
                    existingUser.setFirstName(updatedUser.getFirstName());
                    existingUser.setLastName(updatedUser.getLastName());
                    existingUser.setEmail(updatedUser.getEmail());
                    existingUser.setStatus(updatedUser.getStatus());
                    existingUser.setUpdatedAt(updatedUser.getUpdatedAt());
                    return userMongoRepository.save(existingUser);
                });

        // Execute both updates and return the PostgreSQL result
        return Mono.zip(postgresUpdate, mongoUpdate)
                .map(tuple -> tuple.getT1())
                .doOnNext(user -> log.info("Updated user in both databases: {}", user.getUsername()))
                .onErrorResume(error -> {
                    log.error("Error updating user in both databases: {}", error.getMessage());
                    return Mono.error(new RuntimeException("Failed to update user in both databases"));
                });
    }

    /**
     * Delete user from PostgreSQL
     */
    @Transactional
    public Mono<Void> deleteUserFromPostgres(Long id) {
        return userR2dbcRepository.findById(id)
                .flatMap(user -> {
                    log.info("Deleting user from PostgreSQL: {}", user.getUsername());
                    return userR2dbcRepository.deleteById(id);
                })
                .switchIfEmpty(Mono.error(new RuntimeException("User not found for deletion: " + id)));
    }

    /**
     * Delete user from MongoDB
     */
    public Mono<Void> deleteUserFromMongo(String id) {
        return userMongoRepository.findById(id)
                .flatMap(user -> {
                    log.info("Deleting user from MongoDB: {}", user.getUsername());
                    return userMongoRepository.deleteById(id);
                })
                .switchIfEmpty(Mono.error(new RuntimeException("User not found for deletion: " + id)));
    }

    /**
     * Get user statistics from both databases
     * Demonstrates reactive aggregation and combination
     */
    public Mono<UserStatistics> getUserStatistics() {
        Mono<Long> postgresCount = userR2dbcRepository.count();
        Mono<Long> mongoCount = userMongoRepository.count();
        Mono<Long> activePostgresUsers = userR2dbcRepository.countByStatus(UserStatus.ACTIVE);
        Mono<Long> activeMongoUsers = userMongoRepository.countByStatus(UserStatus.ACTIVE);

        return Mono.zip(postgresCount, mongoCount, activePostgresUsers, activeMongoUsers)
                .map(tuple -> new UserStatistics(
                        tuple.getT1(),
                        tuple.getT2(),
                        tuple.getT3(),
                        tuple.getT4()
                ))
                .doOnNext(stats -> log.info("Retrieved user statistics: {}", stats));
    }

    /**
     * Demonstrates reactive transaction with rollback
     */
    @Transactional
    public Mono<User> createUserWithValidation(User user) {
        return userR2dbcRepository.existsByUsername(user.getUsername())
                .flatMap(exists -> {
                    if (exists) {
                        return Mono.error(new RuntimeException("Username already exists: " + user.getUsername()));
                    }
                    return userR2dbcRepository.existsByEmail(user.getEmail());
                })
                .flatMap(exists -> {
                    if (exists) {
                        return Mono.error(new RuntimeException("Email already exists: " + user.getEmail()));
                    }
                    user.setCreatedAt(LocalDateTime.now());
                    user.setUpdatedAt(LocalDateTime.now());
                    return userR2dbcRepository.save(user);
                })
                .doOnNext(savedUser -> log.info("Created validated user: {}", savedUser.getUsername()));
    }

    /**
     * DTO for user statistics
     */
    public static class UserStatistics {
        private final long postgresUserCount;
        private final long mongoUserCount;
        private final long activePostgresUsers;
        private final long activeMongoUsers;

        public UserStatistics(long postgresUserCount, long mongoUserCount, long activePostgresUsers, long activeMongoUsers) {
            this.postgresUserCount = postgresUserCount;
            this.mongoUserCount = mongoUserCount;
            this.activePostgresUsers = activePostgresUsers;
            this.activeMongoUsers = activeMongoUsers;
        }

        public long getPostgresUserCount() { return postgresUserCount; }
        public long getMongoUserCount() { return mongoUserCount; }
        public long getActivePostgresUsers() { return activePostgresUsers; }
        public long getActiveMongoUsers() { return activeMongoUsers; }
        public long getTotalUsers() { return postgresUserCount + mongoUserCount; }
        public long getTotalActiveUsers() { return activePostgresUsers + activeMongoUsers; }

        @Override
        public String toString() {
            return String.format("UserStatistics{postgres=%d, mongo=%d, activePostgres=%d, activeMongo=%d}",
                    postgresUserCount, mongoUserCount, activePostgresUsers, activeMongoUsers);
        }
    }
}
