package com.example.reactivewebfluxdemo.security;

import lombok.RequiredArgsConstructor;
import org.springframework.security.authentication.ReactiveAuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.userdetails.ReactiveUserDetailsService;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * JWT Authentication Manager for reactive Spring Security.
 *
 * This class demonstrates:
 * - Reactive authentication management
 * - JWT token validation
 * - User details loading
 * - Authentication object creation
 */
@Component
@RequiredArgsConstructor
public class JwtAuthenticationManager implements ReactiveAuthenticationManager {

    private final JwtUtils jwtUtils;
    private final ReactiveUserDetailsService userDetailsService;

    @Override
    public Mono<Authentication> authenticate(Authentication authentication) {
        String authToken = authentication.getCredentials().toString();

        if (!jwtUtils.validateToken(authToken)) {
            return Mono.empty();
        }

        String username = jwtUtils.getUsernameFromToken(authToken);

        return userDetailsService.findByUsername(username)
                .map(userDetails -> createAuthentication(authToken, userDetails))
                .onErrorResume(e -> Mono.empty());
    }

    /**
     * Create authentication object from JWT token and user details
     */
    private Authentication createAuthentication(String token, UserDetails userDetails) {
        return new UsernamePasswordAuthenticationToken(
                userDetails,
                token,
                userDetails.getAuthorities()
        );
    }

    /**
     * Validate JWT token and return username if valid
     */
    public Mono<String> validateTokenAndGetUsername(String token) {
        if (!jwtUtils.validateToken(token)) {
            return Mono.empty();
        }

        String username = jwtUtils.getUsernameFromToken(token);
        return Mono.just(username);
    }

    /**
     * Check if token is valid for user
     */
    public Mono<Boolean> validateTokenForUser(String token, String username) {
        return validateTokenAndGetUsername(token)
                .map(tokenUsername -> tokenUsername.equals(username))
                .defaultIfEmpty(false);
    }
}
