package com.danven.ticketbooking.auth;

import java.util.UUID;

/** Trusted identity exposed to application modules without exposing credentials. */
public interface AuthenticatedAccount {
    /**
     * @return stable account ID from the authenticated server-side session
     */
    UUID id();
}
