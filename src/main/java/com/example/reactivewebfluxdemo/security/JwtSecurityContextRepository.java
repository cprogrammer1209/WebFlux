package com.example.reactivewebfluxdemo.security;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextImpl;
import org.springframework.security.web.server.context.ServerSecurityContextRepository;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * JWT Security Context Repository for reactive Spring Security.
 *
 * This repository demonstrates:
 * - Security context management in reactive WebFlux
 * - JWT token extraction from requests
 * - Authentication loading and validation
 * - Security context persistence
 */
@Component
@RequiredArgsConstructor
public class JwtSecurityContextRepository implements ServerSecurityContextRepository {

    private final JwtAuthenticationManager authenticationManager;

    private static final String BEARER_PREFIX = "Bearer ";

    @Override
    public Mono<Void> save(ServerWebExchange exchange, SecurityContext context) {
        // JWT is stateless, so we don't need to save the security context
        return Mono.empty();
    }

    @Override
    public Mono<SecurityContext> load(ServerWebExchange exchange) {
        return Mono.justOrEmpty(exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION))
                .filter(header -> header.startsWith(BEARER_PREFIX))
                .map(header -> header.substring(BEARER_PREFIX.length()))
                .filter(token -> !token.isEmpty())
                .flatMap(token -> authenticationManager.authenticate(new JwtAuthenticationToken(token, null)))
                .map(authentication -> new SecurityContextImpl(authentication));
    }
}
