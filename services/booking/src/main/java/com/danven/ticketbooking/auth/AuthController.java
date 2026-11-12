package com.danven.ticketbooking.auth;

import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Session identity and CSRF bootstrap; login/logout are handled by the security filter chain. */
@RestController
@RequestMapping("/api/v1/auth")
class AuthController {
    /**
     * Obtains a CSRF token, creating an anonymous session if needed. Fetch again after login/logout.
     *
     * @param token framework-provided request token
     * @return token and header name to use on state-changing requests
     */
    @GetMapping("/csrf")
    CsrfResponse csrf(CsrfToken token) {
        return new CsrfResponse(token.getHeaderName(), token.getToken());
    }

    /**
     * Identifies the current session; unauthenticated requests are rejected with HTTP 401.
     *
     * @param principal authenticated account supplied by Spring Security
     * @return stable user identity without password or session data
     */
    @GetMapping("/me")
    CurrentUserResponse me(@AuthenticationPrincipal AccountPrincipal principal) {
        return CurrentUserResponse.from(principal);
    }

    /**
     * CSRF bootstrap response, never an authentication credential.
     *
     * @param headerName CSRF request header name
     * @param token request token, distinct from the session ID
     */
    record CsrfResponse(String headerName, String token) {}
}
