package com.example.reactivewebfluxdemo.security;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.method.configuration.EnableReactiveMethodSecurity;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.core.userdetails.MapReactiveUserDetailsService;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.authentication.ServerAuthenticationEntryPoint;
import org.springframework.security.web.server.authorization.ServerAccessDeniedHandler;

/**
 * Spring Security configuration for WebFlux.
 *
 * This configuration demonstrates:
 * - Reactive security configuration
 * - JWT authentication
 * - Basic authentication
 * - Role-based access control
 * - Custom authentication and authorization
 * - Security for different endpoints
 */
@Configuration
@EnableWebFluxSecurity
@EnableReactiveMethodSecurity
@RequiredArgsConstructor
public class SecurityConfig {

    private final JwtAuthenticationManager jwtAuthenticationManager;
    private final JwtServerAuthenticationConverter jwtAuthenticationConverter;

    /**
     * Main security filter chain configuration.
     * Demonstrates comprehensive WebFlux security setup.
     */
    @Bean
    public SecurityWebFilterChain securityWebFilterChain(ServerHttpSecurity http) {
        return http
                // Enable CORS
                .cors(cors -> cors.disable())

                // Disable CSRF for stateless APIs
                .csrf(csrf -> csrf.disable())

                // Configure authorization rules
                .authorizeExchange(exchanges -> exchanges
                        // Public endpoints (no authentication required)
                        .pathMatchers("/actuator/**").permitAll()
                        .pathMatchers("/auth/**").permitAll()
                        .pathMatchers("/public/**").permitAll()
                        .pathMatchers("/error").permitAll()
                        .pathMatchers("/favicon.ico").permitAll()

                        // Reactor demo endpoints (public for learning purposes)
                        .pathMatchers(HttpMethod.GET, "/reactor/**").permitAll()
                        .pathMatchers(HttpMethod.GET, "/sse/**").permitAll()

                        // Error handling demos (public)
                        .pathMatchers(HttpMethod.GET, "/error-handling/**").permitAll()

                        // User registration (public)
                        .pathMatchers(HttpMethod.POST, "/users/**").permitAll()

                        // Admin-only endpoints
                        .pathMatchers("/admin/**").hasRole("ADMIN")

                        // User endpoints (authenticated users)
                        .pathMatchers("/users/**").hasAnyRole("USER", "ADMIN")

                        // WebSocket endpoints
                        .pathMatchers("/ws/**").hasAnyRole("USER", "ADMIN")

                        // RSocket endpoints
                        .pathMatchers("/rsocket/**").hasAnyRole("USER", "ADMIN")

                        // All other endpoints require authentication
                        .anyExchange().authenticated()
                )

                // Configure authentication
                .authenticationManager(jwtAuthenticationManager)
                .securityContextRepository(new JwtSecurityContextRepository())

                // Configure form login (for basic auth endpoints)
                .formLogin(formLogin -> formLogin
                        .loginPage("/auth/login")
                        .authenticationSuccessHandler(new JwtAuthenticationSuccessHandler())
                        .authenticationFailureHandler(new JwtAuthenticationFailureHandler())
                )

                // Configure HTTP Basic authentication
                .httpBasic(httpBasic -> httpBasic
                        .authenticationManager(jwtAuthenticationManager)
                )

                // Configure logout
                .logout(logout -> logout
                        .logoutUrl("/auth/logout")
                        .logoutHandler(new JwtLogoutHandler())
                        .logoutSuccessHandler(new JwtLogoutSuccessHandler())
                )

                // Exception handling
                .exceptionHandling(exceptionHandling -> exceptionHandling
                        .authenticationEntryPoint(authenticationEntryPoint())
                        .accessDeniedHandler(accessDeniedHandler())
                )

                .build();
    }

    /**
     * User details service with in-memory users.
     * Demonstrates user management for authentication.
     */
    @Bean
    public MapReactiveUserDetailsService userDetailsService() {
        UserDetails admin = User.builder()
                .username("admin")
                .password(passwordEncoder().encode("admin123"))
                .roles("ADMIN", "USER")
                .build();

        UserDetails user = User.builder()
                .username("user")
                .password(passwordEncoder().encode("user123"))
                .roles("USER")
                .build();

        UserDetails guest = User.builder()
                .username("guest")
                .password(passwordEncoder().encode("guest123"))
                .roles("GUEST")
                .build();

        return new MapReactiveUserDetailsService(admin, user, guest);
    }

    /**
     * Password encoder for secure password hashing.
     */
    @Bean
    public PasswordEncoder passwordEncoder() {
        return new BCryptPasswordEncoder();
    }

    /**
     * JWT utility bean for token operations.
     */
    @Bean
    public JwtUtils jwtUtils() {
        return new JwtUtils();
    }

    /**
     * Authentication entry point for unauthorized requests.
     */
    @Bean
    public ServerAuthenticationEntryPoint authenticationEntryPoint() {
        return new JwtAuthenticationEntryPoint();
    }

    /**
     * Access denied handler for forbidden requests.
     */
    @Bean
    public ServerAccessDeniedHandler accessDeniedHandler() {
        return new JwtAccessDeniedHandler();
    }
}
