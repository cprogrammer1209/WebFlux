package com.example.reactivewebfluxdemo.controller;

import com.example.reactivewebfluxdemo.security.JwtUtils;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.authentication.ReactiveAuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.userdetails.ReactiveUserDetailsService;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.util.Map;

/**
 * Authentication Controller demonstrating JWT-based authentication.
 *
 * This controller shows:
 * - JWT token generation
 * - User authentication
 * - Token refresh
 * - Logout handling
 * - Authentication status checking
 */
@RestController
@RequestMapping("/auth")
@RequiredArgsConstructor
public class AuthController {

    private final ReactiveAuthenticationManager authenticationManager;
    private final ReactiveUserDetailsService userDetailsService;
    private final JwtUtils jwtUtils;

    /**
     * POST /auth/login - Authenticate user and return JWT token
     * Demonstrates JWT token generation on successful authentication
     */
    @PostMapping("/login")
    public Mono<ResponseEntity<AuthResponse>> login(@RequestBody LoginRequest loginRequest) {
        Authentication authentication = new UsernamePasswordAuthenticationToken(
                loginRequest.getUsername(),
                loginRequest.getPassword()
        );

        return authenticationManager.authenticate(authentication)
                .map(auth -> {
                    String token = jwtUtils.generateToken(auth);
                    String refreshToken = jwtUtils.generateRefreshToken(auth);

                    return ResponseEntity.ok(new AuthResponse(
                            "Login successful",
                            token,
                            refreshToken,
                            jwtUtils.getUsernameFromToken(token),
                            auth.getAuthorities().toString()
                    ));
                })
                .onErrorResume(error -> Mono.just(ResponseEntity.badRequest()
                        .body(new AuthResponse("Invalid credentials", null, null, null, null))));
    }

    /**
     * POST /auth/refresh - Refresh JWT token using refresh token
     * Demonstrates token refresh functionality
     */
    @PostMapping("/refresh")
    public Mono<ResponseEntity<AuthResponse>> refreshToken(@RequestBody RefreshTokenRequest request) {
        String refreshToken = request.getRefreshToken();

        if (!jwtUtils.validateToken(refreshToken)) {
            return Mono.just(ResponseEntity.badRequest()
                    .body(new AuthResponse("Invalid refresh token", null, null, null, null)));
        }

        String username = jwtUtils.getUsernameFromToken(refreshToken);
        String newToken = jwtUtils.generateTokenFromUsername(username);
        String newRefreshToken = jwtUtils.generateRefreshToken(
                new UsernamePasswordAuthenticationToken(username, null)
        );

        return Mono.just(ResponseEntity.ok(new AuthResponse(
                "Token refreshed successfully",
                newToken,
                newRefreshToken,
                username,
                "REFRESHED"
        )));
    }

    /**
     * POST /auth/register - Register new user (simplified)
     * Demonstrates user registration with JWT
     */
    @PostMapping("/register")
    public Mono<ResponseEntity<AuthResponse>> register(@RequestBody RegisterRequest registerRequest) {
        // In a real application, you would validate and save the user
        // For demo purposes, we'll just return a success response

        return userDetailsService.findByUsername(registerRequest.getUsername())
                .flatMap(existingUser -> Mono.just(ResponseEntity.badRequest()
                        .body(new AuthResponse("Username already exists", null, null, null, null))))
                .switchIfEmpty(Mono.just(ResponseEntity.ok(new AuthResponse(
                        "User registered successfully. Please login.",
                        null,
                        null,
                        registerRequest.getUsername(),
                        "REGISTERED"
                ))));
    }

    /**
     * GET /auth/me - Get current user information
     * Demonstrates accessing authenticated user information
     */
    @GetMapping("/me")
    public Mono<ResponseEntity<UserInfo>> getCurrentUser(Authentication authentication) {
        if (authentication == null || !authentication.isAuthenticated()) {
            return Mono.just(ResponseEntity.badRequest().body(null));
        }

        String username = authentication.getName();

        return userDetailsService.findByUsername(username)
                .map(userDetails -> ResponseEntity.ok(new UserInfo(
                        userDetails.getUsername(),
                        userDetails.getAuthorities().toString(),
                        userDetails.isEnabled(),
                        userDetails.isAccountNonExpired(),
                        userDetails.isCredentialsNonExpired(),
                        userDetails.isAccountNonLocked()
                )))
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    /**
     * POST /auth/validate - Validate JWT token
     * Demonstrates token validation endpoint
     */
    @PostMapping("/validate")
    public Mono<ResponseEntity<TokenValidationResponse>> validateToken(@RequestBody TokenValidationRequest request) {
        boolean isValid = jwtUtils.validateToken(request.getToken());

        if (!isValid) {
            return Mono.just(ResponseEntity.ok(new TokenValidationResponse(false, "Invalid token", null)));
        }

        String username = jwtUtils.getUsernameFromToken(request.getToken());
        boolean isExpired = jwtUtils.isTokenExpired(request.getToken());

        return Mono.just(ResponseEntity.ok(new TokenValidationResponse(
                !isExpired,
                isExpired ? "Token expired" : "Token valid",
                username
        )));
    }

    /**
     * POST /auth/logout - Logout (client-side token invalidation)
     * Demonstrates logout handling (JWT is stateless, so this is mainly client-side)
     */
    @PostMapping("/logout")
    public Mono<ResponseEntity<Map<String, String>>> logout() {
        // In JWT, logout is typically handled client-side by removing the token
        // Server-side token blacklisting could be implemented here if needed
        return Mono.just(ResponseEntity.ok(Map.of(
                "message", "Logout successful",
                "note", "Please remove the JWT token from client storage"
        )));
    }

    /**
     * GET /auth/public - Public endpoint (no authentication required)
     * Demonstrates public access
     */
    @GetMapping("/public")
    public Mono<ResponseEntity<Map<String, String>>> publicEndpoint() {
        return Mono.just(ResponseEntity.ok(Map.of(
                "message", "This is a public endpoint",
                "authenticated", "false"
        )));
    }

    // DTO classes

    public static class LoginRequest {
        private String username;
        private String password;

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }
    }

    public static class RegisterRequest {
        private String username;
        private String email;
        private String password;

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getEmail() { return email; }
        public void setEmail(String email) { this.email = email; }
        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }
    }

    public static class RefreshTokenRequest {
        private String refreshToken;

        public String getRefreshToken() { return refreshToken; }
        public void setRefreshToken(String refreshToken) { this.refreshToken = refreshToken; }
    }

    public static class TokenValidationRequest {
        private String token;

        public String getToken() { return token; }
        public void setToken(String token) { this.token = token; }
    }

    public static class AuthResponse {
        private final String message;
        private final String token;
        private final String refreshToken;
        private final String username;
        private final String authorities;

        public AuthResponse(String message, String token, String refreshToken, String username, String authorities) {
            this.message = message;
            this.token = token;
            this.refreshToken = refreshToken;
            this.username = username;
            this.authorities = authorities;
        }

        public String getMessage() { return message; }
        public String getToken() { return token; }
        public String getRefreshToken() { return refreshToken; }
        public String getUsername() { return username; }
        public String getAuthorities() { return authorities; }
    }

    public static class UserInfo {
        private final String username;
        private final String authorities;
        private final boolean enabled;
        private final boolean accountNonExpired;
        private final boolean credentialsNonExpired;
        private final boolean accountNonLocked;

        public UserInfo(String username, String authorities, boolean enabled, boolean accountNonExpired,
                       boolean credentialsNonExpired, boolean accountNonLocked) {
            this.username = username;
            this.authorities = authorities;
            this.enabled = enabled;
            this.accountNonExpired = accountNonExpired;
            this.credentialsNonExpired = credentialsNonExpired;
            this.accountNonLocked = accountNonLocked;
        }

        public String getUsername() { return username; }
        public String getAuthorities() { return authorities; }
        public boolean isEnabled() { return enabled; }
        public boolean isAccountNonExpired() { return accountNonExpired; }
        public boolean isCredentialsNonExpired() { return credentialsNonExpired; }
        public boolean isAccountNonLocked() { return accountNonLocked; }
    }

    public static class TokenValidationResponse {
        private final boolean valid;
        private final String message;
        private final String username;

        public TokenValidationResponse(boolean valid, String message, String username) {
            this.valid = valid;
            this.message = message;
            this.username = username;
        }

        public boolean isValid() { return valid; }
        public String getMessage() { return message; }
        public String getUsername() { return username; }
    }
}
