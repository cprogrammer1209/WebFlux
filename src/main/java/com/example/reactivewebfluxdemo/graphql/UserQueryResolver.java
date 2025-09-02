package com.example.reactivewebfluxdemo.graphql;

import com.example.reactivewebfluxdemo.model.User;
import com.example.reactivewebfluxdemo.service.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.stereotype.Controller;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * GraphQL Query Resolver for User operations.
 *
 * This resolver demonstrates:
 * - GraphQL query mapping in Spring WebFlux
 * - Reactive GraphQL resolvers
 * - Parameter handling in GraphQL
 * - Integration with reactive services
 */
@Controller
@RequiredArgsConstructor
public class UserQueryResolver {

    private final UserService userService;

    /**
     * GraphQL Query: Get user by ID
     * Usage: query { user(id: "1") { id username email } }
     */
    @QueryMapping
    public Mono<User> user(@Argument Long id) {
        return userService.findUserByIdFromPostgres(id);
    }

    /**
     * GraphQL Query: Get user by username
     * Usage: query { userByUsername(username: "johndoe") { id username email } }
     */
    @QueryMapping
    public Mono<User> userByUsername(@Argument String username) {
        return userService.findUserByUsernameFromMongo(username);
    }

    /**
     * GraphQL Query: Get all users from PostgreSQL
     * Usage: query { allUsersPostgres { id username email } }
     */
    @QueryMapping
    public Flux<User> allUsersPostgres() {
        return userService.getAllUsersFromPostgres();
    }

    /**
     * GraphQL Query: Get all users from MongoDB
     * Usage: query { allUsersMongo { id username email } }
     */
    @QueryMapping
    public Flux<User> allUsersMongo() {
        return userService.getAllUsersFromMongo();
    }

    /**
     * GraphQL Query: Get user statistics
     * Usage: query { userStats { postgresUserCount mongoUserCount } }
     */
    @QueryMapping
    public Mono<UserService.UserStatistics> userStats() {
        return userService.getUserStatistics();
    }

    /**
     * GraphQL Query: Search users in PostgreSQL
     * Usage: query { searchUsersPostgres(search: "john", status: ACTIVE) { id username email } }
     */
    @QueryMapping
    public Flux<User> searchUsersPostgres(@Argument String search,
                                         @Argument com.example.reactivewebfluxdemo.model.UserStatus status) {
        return userService.searchUsersInPostgres(search, status);
    }

    /**
     * GraphQL Query: Search users in MongoDB
     * Usage: query { searchUsersMongo(search: "john") { id username email } }
     */
    @QueryMapping
    public Flux<User> searchUsersMongo(@Argument String search) {
        return userService.searchUsersInMongo(search);
    }
}
