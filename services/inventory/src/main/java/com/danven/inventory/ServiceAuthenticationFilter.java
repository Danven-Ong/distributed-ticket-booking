package com.danven.inventory;

import jakarta.servlet.*;
import jakarta.servlet.http.*;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** Configured read integration principal; customer cookies never authenticate internal APIs. */
@Component
class ServiceAuthenticationFilter extends OncePerRequestFilter {
    private final byte[] expected;

    ServiceAuthenticationFilter(@Value("${inventory.read-token}") String token) {
        if (token.isBlank()) {
            throw new IllegalArgumentException("Inventory read token required");
        }
        expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (request.getMethod().equals("GET") && request.getRequestURI().matches("/actuator/health(?:/.*)?")) {
            chain.doFilter(request, response);
            return;
        }
        String token = request.getHeader("Authorization");
        if (token == null || !MessageDigest.isEqual(expected, token.getBytes(StandardCharsets.UTF_8))) {
            response.setStatus(401);
            response.setContentType("application/problem+json");
            response.getWriter().write("{\"status\":401,\"title\":\"Service authentication required\"}");
            return;
        }
        if (!request.getRequestURI().startsWith("/internal/v1/")) {
            response.setStatus(403);
            return;
        }
        request.setAttribute("integration", "catalog-operator");
        String requestId = request.getHeader("X-Request-ID");
        if (requestId != null && requestId.matches("[A-Za-z0-9._:-]{1,128}")) {
            response.setHeader("X-Request-ID", requestId);
        }
        response.setHeader("Cache-Control", "no-store");
        chain.doFilter(request, response);
    }
}
