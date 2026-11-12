package com.danven.ticketbooking.auth;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.stereotype.Repository;

import java.util.UUID;

/** Authentication owns account lookup; usernames are exact, case-sensitive identifiers. */
@Repository
class AccountRepository implements UserDetailsService {
    private final JdbcTemplate jdbc;

    AccountRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Loads credentials for Spring Security, never for an API response.
     *
     * @param username exact login identifier
     * @return account principal with its stable UUID and password hash
     * @throws UsernameNotFoundException if the username does not exist
     */
    @Override
    public AccountPrincipal loadUserByUsername(String username) {
        return jdbc
                .query(
                        "SELECT id, username, password_hash, enabled FROM auth.account WHERE username = ?",
                        (rs, row) ->
                                new AccountPrincipal(
                                        rs.getObject("id", UUID.class),
                                        rs.getString("username"),
                                        rs.getString("password_hash"),
                                        rs.getBoolean("enabled")),
                        username)
                .stream()
                .findFirst()
                .orElseThrow(() -> new UsernameNotFoundException("Invalid credentials"));
    }
}
