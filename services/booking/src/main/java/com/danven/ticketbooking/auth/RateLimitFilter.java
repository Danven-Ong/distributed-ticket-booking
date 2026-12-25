package com.danven.ticketbooking.auth;

import com.danven.ticketbooking.platform.redis.RateLimiter;

import jakarta.servlet.*;
import jakarta.servlet.http.*;

import org.springframework.http.HttpMethod;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * Answers 429 when new holds or logins arrive too often, before any of their work starts. Only these two are limited:
 * checkout, payment and cancellation belong to customers who already hold seats and must be able to finish.
 */
final class RateLimitFilter extends OncePerRequestFilter {
    private static final RequestMatcher HOLD = post("/api/v1/holds");
    private static final RequestMatcher LOGIN = post("/api/v1/auth/login");
    private final RateLimiter limiter;

    RateLimitFilter(RateLimiter limiter) {
        this.limiter = limiter;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        var decision = decide(request);
        if (decision == null || !decision.refused()) {
            chain.doFilter(request, response);
            return;
        }
        long seconds = Math.max(1, Math.ceilDiv(decision.retryAfter().toMillis(), 1000));
        String detail =
                decision.result() == RateLimiter.Result.OVERALL_LIMIT
                        ? "Many customers are reserving seats right now."
                        : "Too many attempts.";
        response.setStatus(429);
        response.setContentType("application/problem+json");
        response.setHeader("Cache-Control", "no-store");
        response.setHeader("Retry-After", Long.toString(seconds));
        response.getWriter()
                .write(
                        "{\"type\":\"about:blank\",\"title\":\"Too Many Requests\",\"status\":429,\"detail\":\""
                                + detail
                                + " Nothing was saved; try again in "
                                + seconds
                                + (seconds == 1 ? " second" : " seconds")
                                + ".\"}");
    }

    /** Returns null for a request without a limit, including a hold without a session, which security answers with 401. */
    private RateLimiter.Decision decide(HttpServletRequest request) {
        if (LOGIN.matches(request)) {
            // Read as the login itself reads it, so spaces around a name do not make it a new one.
            String username = request.getParameter("username");
            return limiter.login(username == null ? "" : username.trim(), request.getRemoteAddr());
        }
        if (HOLD.matches(request)) {
            var authentication = SecurityContextHolder.getContext().getAuthentication();
            if (authentication != null && authentication.getPrincipal() instanceof AuthenticatedAccount account) {
                return limiter.hold(account.id());
            }
        }
        return null;
    }

    private static RequestMatcher post(String path) {
        return PathPatternRequestMatcher.withDefaults().matcher(HttpMethod.POST, path);
    }
}
