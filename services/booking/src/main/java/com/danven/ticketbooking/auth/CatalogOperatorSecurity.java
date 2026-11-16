package com.danven.ticketbooking.auth;

import jakarta.servlet.*;
import jakarta.servlet.http.*;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** Separate machine-authenticated operator boundary; never falls back to a customer session. */
@Configuration(proxyBeanMethods = false)
class CatalogOperatorSecurity {
    @Bean
    @Order(0)
    SecurityFilterChain catalogOperatorChain(HttpSecurity http, @Value("${catalog.operator-token:}") String token)
            throws Exception {
        var filter =
                new OncePerRequestFilter() {
                    @Override
                    protected void doFilterInternal(
                            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                            throws ServletException, IOException {
                        String actual = request.getHeader("Authorization");
                        if (token.isBlank()
                                || actual == null
                                || !MessageDigest.isEqual(
                                        ("Bearer " + token).getBytes(StandardCharsets.UTF_8),
                                        actual.getBytes(StandardCharsets.UTF_8))) {
                            response.setStatus(401);
                            response.setContentType("application/problem+json");
                            response.getWriter()
                                    .write("{\"status\":401,\"title\":\"Catalog operator authentication required\"}");
                            return;
                        }
                        chain.doFilter(request, response);
                    }
                };
        return http.securityMatcher("/internal/v1/catalog/**")
                .csrf(c -> c.disable())
                .sessionManagement(c -> c.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(c -> c.anyRequest().permitAll())
                .addFilterBefore(filter, UsernamePasswordAuthenticationFilter.class)
                .build();
    }
}
