package com.danven.ticketbooking.auth;

import java.util.UUID;

/**
 * Public identity projection without credentials or session identifiers.
 *
 * @param id stable account ID for future ownership checks
 * @param username exact login identifier
 */
record CurrentUserResponse(UUID id, String username) {
    static CurrentUserResponse from(AccountPrincipal principal) {
        return new CurrentUserResponse(principal.id(), principal.getUsername());
    }
}
