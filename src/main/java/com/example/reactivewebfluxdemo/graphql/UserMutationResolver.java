package com.example.reactivewebfluxdemo.graphql;

import com.example.reactivewebfluxdemo.model.User;
import com.example.reactivewebfluxdemo.service.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.MutationMapping;
import org.springframework.stereotype.Controller;
import reactor.core.publisher.Mono;

/**
 * GraphQL Mutation Resolver for User operations.
 *
 * This resolver demonstrates:
 * - GraphQL mutation mapping
 * - Reactive GraphQL mutations
 * - Input validation in GraphQL
 * - Error handling in GraphQL mutations
 */
@Controller
@RequiredArgsConstructor
public class UserMutationResolver {

    private final UserService userService;

    /**
     * GraphQL Mutation: Create user in PostgreSQL
     * Usage: mutation { createUserPostgres(input: { username: "johndoe", email: "john@example.com", firstName: "John", lastName: "Doe" }) { id username email } }
     */
    @MutationMapping
    public Mono<User> createUserPostgres(@Argument CreateUserInput input) {
        User user = new User();
        user.setUsername(input.getUsername());
        user.setEmail(input.getEmail());
        user.setFirstName(input.getFirstName());
        user.setLastName(input.getLastName());

        return userService.createUserInPostgres(user);
    }

    /**
     * GraphQL Mutation: Create user in MongoDB
     * Usage: mutation { createUserMongo(input: { username: "johndoe", email: "john@example.com", firstName: "John", lastName: "Doe" }) { id username email } }
     */
    @MutationMapping
    public Mono<User> createUserMongo(@Argument CreateUserInput input) {
        User user = new User();
        user.setUsername(input.getUsername());
        user.setEmail(input.getEmail());
        user.setFirstName(input.getFirstName());
        user.setLastName(input.getLastName());

        return userService.createUserInMongo(user);
    }

    /**
     * GraphQL Mutation: Create user with validation
     * Usage: mutation { createUserWithValidation(input: { username: "johndoe", email: "john@example.com", firstName: "John", lastName: "Doe" }) { id username email } }
     */
    @MutationMapping
    public Mono<User> createUserWithValidation(@Argument CreateUserInput input) {
        User user = new User();
        user.setUsername(input.getUsername());
        user.setEmail(input.getEmail());
        user.setFirstName(input.getFirstName());
        user.setLastName(input.getLastName());

        return userService.createUserWithValidation(user);
    }

    /**
     * GraphQL Mutation: Delete user from PostgreSQL
     * Usage: mutation { deleteUserPostgres(id: 1) }
     */
    @MutationMapping
    public Mono<String> deleteUserPostgres(@Argument Long id) {
        return userService.deleteUserFromPostgres(id)
                .then(Mono.just("User deleted successfully from PostgreSQL"))
                .onErrorResume(error -> Mono.just("Error deleting user: " + error.getMessage()));
    }

    /**
     * GraphQL Mutation: Delete user from MongoDB
     * Usage: mutation { deleteUserMongo(id: "507f1f77bcf86cd799439011") }
     */
    @MutationMapping
    public Mono<String> deleteUserMongo(@Argument String id) {
        return userService.deleteUserFromMongo(id)
                .then(Mono.just("User deleted successfully from MongoDB"))
                .onErrorResume(error -> Mono.just("Error deleting user: " + error.getMessage()));
    }

    /**
     * GraphQL Mutation: Update user in both databases
     * Usage: mutation { updateUserBoth(postgresId: 1, mongoId: "507f1f77bcf86cd799439011", firstName: "Updated", lastName: "Name") { id username email } }
     */
    @MutationMapping
    public Mono<User> updateUserBoth(@Argument Long postgresId,
                                    @Argument String mongoId,
                                    @Argument String firstName,
                                    @Argument String lastName) {
        User updatedUser = new User();
        updatedUser.setFirstName(firstName);
        updatedUser.setLastName(lastName);

        return userService.updateUserInBothDatabases(postgresId, mongoId, updatedUser);
    }

    /**
     * Input class for user creation
     */
    public static class CreateUserInput {
        private String username;
        private String email;
        private String firstName;
        private String lastName;

        // Getters and setters
        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getEmail() { return email; }
        public void setEmail(String email) { this.email = email; }
        public String getFirstName() { return firstName; }
        public void setFirstName(String firstName) { this.firstName = firstName; }
        public String getLastName() { return lastName; }
        public void setLastName(String lastName) { this.lastName = lastName; }
    }
}
