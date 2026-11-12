package com.danven.ticketbooking.auth;

import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.userdetails.User;

import java.io.Serial;
import java.util.UUID;

/** Session principal with a stable ownership ID; credentials are erased after authentication. */
final class AccountPrincipal extends User implements AuthenticatedAccount {
    @Serial private static final long serialVersionUID = 1L;
    private final UUID id;

    AccountPrincipal(UUID id, String username, String hash, boolean enabled) {
        super(username, hash, enabled, true, true, true, AuthorityUtils.createAuthorityList("ROLE_USER"));
        this.id = id;
    }

    public UUID id() {
        return id;
    }
}
