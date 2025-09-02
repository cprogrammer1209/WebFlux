package com.example.reactivewebfluxdemo.security;

import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;

import java.util.Collection;

/**
 * JWT Authentication Token for Spring Security.
 *
 * This class demonstrates:
 * - Custom authentication token implementation
 * - JWT token integration with Spring Security
 * - Principal and credentials handling
 * - Authorities management
 */
public class JwtAuthenticationToken extends AbstractAuthenticationToken {

    private final String token;
    private final Object principal;

    /**
     * Constructor for unauthenticated token
     */
    public JwtAuthenticationToken(String token, String username) {
        super(null);
        this.token = token;
        this.principal = username;
        setAuthenticated(false);
    }

    /**
     * Constructor for authenticated token
     */
    public JwtAuthenticationToken(Object principal, String token, Collection<? extends GrantedAuthority> authorities) {
        super(authorities);
        this.principal = principal;
        this.token = token;
        setAuthenticated(true);
    }

    @Override
    public Object getCredentials() {
        return token;
    }

    @Override
    public Object getPrincipal() {
        return principal;
    }

    public String getToken() {
        return token;
    }
}
