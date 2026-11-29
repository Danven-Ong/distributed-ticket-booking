package com.danven.reporting;

import jakarta.servlet.*;
import jakarta.servlet.http.*;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** One configured read principal for the report API; health probes stay open. Reports are never cached. */
@Component
class ReportingAuthenticationFilter extends OncePerRequestFilter {
    private final byte[] expected;

    ReportingAuthenticationFilter(@Value("${reporting.read-token}") String token) {
        if (token.isBlank()) {
            throw new IllegalArgumentException("Reporting read token required");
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
            response.getWriter().write("{\"status\":401,\"title\":\"Report authentication required\"}");
            return;
        }
        response.setHeader("Cache-Control", "no-store");
        chain.doFilter(request, response);
    }
}
