package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.model.User;
import com.example.reactivewebfluxdemo.model.UserStatus;
import com.example.reactivewebfluxdemo.service.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import javax.validation.Valid;

/**
 * REST Controller demonstrating reactive database operations.
 *
 * This controller shows:
 * - CRUD operations with reactive repositories
 * - Database-specific endpoints (PostgreSQL vs MongoDB)
 * - Streaming database queries
 * - Error handling in reactive context
 * - Validation with reactive types
 */
@RestController
@RequestMapping("/users")
@RequiredArgsConstructor
public class UserController {

    private final UserService userService;

    /**
     * POST /users/postgres - Create user in PostgreSQL
     * Demonstrates R2DBC reactive database operations
     */
    @PostMapping("/postgres")
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<User> createUserInPostgres(@Valid @RequestBody User user) {
        return userService.createUserInPostgres(user);
    }

    /**
     * POST /users/mongo - Create user in MongoDB
     * Demonstrates reactive MongoDB operations
     */
    @PostMapping("/mongo")
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<User> createUserInMongo(@Valid @RequestBody User user) {
        return userService.createUserInMongo(user);
    }

    /**
     * GET /users/postgres/{id} - Get user from PostgreSQL by ID
     */
    @GetMapping("/postgres/{id}")
    public Mono<ResponseEntity<User>> getUserFromPostgres(@PathVariable Long id) {
        return userService.findUserByIdFromPostgres(id)
                .map(ResponseEntity::ok)
                .onErrorResume(e -> Mono.just(ResponseEntity.notFound().build()));
    }

    /**
     * GET /users/mongo/{username} - Get user from MongoDB by username
     */
    @GetMapping("/mongo/{username}")
    public Mono<ResponseEntity<User>> getUserFromMongo(@PathVariable String username) {
        return userService.findUserByUsernameFromMongo(username)
                .map(ResponseEntity::ok)
                .onErrorResume(e -> Mono.just(ResponseEntity.notFound().build()));
    }

    /**
     * GET /users/postgres/stream - Stream all users from PostgreSQL
     * Demonstrates streaming database queries for large datasets
     */
    @GetMapping(value = "/postgres/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<User> streamUsersFromPostgres() {
        return userService.getAllUsersFromPostgres();
    }

    /**
     * GET /users/mongo/stream - Stream all users from MongoDB
     */
    @GetMapping(value = "/mongo/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<User> streamUsersFromMongo() {
        return userService.getAllUsersFromMongo();
    }

    /**
     * GET /users/postgres - Get all users from PostgreSQL
     */
    @GetMapping("/postgres")
    public Flux<User> getAllUsersFromPostgres() {
        return userService.getAllUsersFromPostgres();
    }

    /**
     * GET /users/mongo - Get all users from MongoDB
     */
    @GetMapping("/mongo")
    public Flux<User> getAllUsersFromMongo() {
        return userService.getAllUsersFromMongo();
    }

    /**
     * GET /users/postgres/search - Search users in PostgreSQL
     * Query parameters: search (string), status (enum)
     */
    @GetMapping("/postgres/search")
    public Flux<User> searchUsersInPostgres(
            @RequestParam String search,
            @RequestParam(required = false) UserStatus status) {

        UserStatus searchStatus = status != null ? status : UserStatus.ACTIVE;
        return userService.searchUsersInPostgres(search, searchStatus);
    }

    /**
     * GET /users/mongo/search - Search users in MongoDB
     */
    @GetMapping("/mongo/search")
    public Flux<User> searchUsersInMongo(@RequestParam String search) {
        return userService.searchUsersInMongo(search);
    }

    /**
     * PUT /users/both/{postgresId}/{mongoId} - Update user in both databases
     * Demonstrates dual-write pattern and consistency across databases
     */
    @PutMapping("/both/{postgresId}/{mongoId}")
    public Mono<ResponseEntity<User>> updateUserInBothDatabases(
            @PathVariable Long postgresId,
            @PathVariable String mongoId,
            @Valid @RequestBody User updatedUser) {

        return userService.updateUserInBothDatabases(postgresId, mongoId, updatedUser)
                .map(ResponseEntity::ok)
                .onErrorResume(e -> Mono.just(ResponseEntity.badRequest().build()));
    }

    /**
     * DELETE /users/postgres/{id} - Delete user from PostgreSQL
     */
    @DeleteMapping("/postgres/{id}")
    public Mono<ResponseEntity<Void>> deleteUserFromPostgres(@PathVariable Long id) {
        return userService.deleteUserFromPostgres(id)
                .then(Mono.just(ResponseEntity.noContent().<Void>build()))
                .onErrorResume(e -> Mono.just(ResponseEntity.notFound().build()));
    }

    /**
     * DELETE /users/mongo/{id} - Delete user from MongoDB
     */
    @DeleteMapping("/mongo/{id}")
    public Mono<ResponseEntity<Void>> deleteUserFromMongo(@PathVariable String id) {
        return userService.deleteUserFromMongo(id)
                .then(Mono.just(ResponseEntity.noContent().<Void>build()))
                .onErrorResume(e -> Mono.just(ResponseEntity.notFound().build()));
    }

    /**
     * GET /users/stats - Get user statistics from both databases
     * Demonstrates reactive aggregation across multiple data sources
     */
    @GetMapping("/stats")
    public Mono<UserService.UserStatistics> getUserStatistics() {
        return userService.getUserStatistics();
    }

    /**
     * POST /users/postgres/validated - Create user with validation in PostgreSQL
     * Demonstrates reactive validation and transaction rollback
     */
    @PostMapping("/postgres/validated")
    public Mono<ResponseEntity<User>> createUserWithValidation(@Valid @RequestBody User user) {
        return userService.createUserWithValidation(user)
                .map(createdUser -> ResponseEntity.status(HttpStatus.CREATED).body(createdUser))
                .onErrorResume(e -> Mono.just(ResponseEntity.badRequest().build()));
    }

    /**
     * GET /users/postgres/count/{status} - Count users by status in PostgreSQL
     * Demonstrates reactive counting operations
     */
    @GetMapping("/postgres/count/{status}")
    public Mono<Long> countUsersByStatusInPostgres(@PathVariable UserStatus status) {
        // This would require a repository method - simplified for demo
        return Mono.just(0L); // Placeholder
    }

    /**
     * GET /users/mongo/count/{status} - Count users by status in MongoDB
     */
    @GetMapping("/mongo/count/{status}")
    public Mono<Long> countUsersByStatusInMongo(@PathVariable UserStatus status) {
        // This would require a repository method - simplified for demo
        return Mono.just(0L); // Placeholder
    }
}
