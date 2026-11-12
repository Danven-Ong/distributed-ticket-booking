package com.danven.ticketbooking.auth;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;

import java.util.UUID;

/** Opt-in synthetic accounts for local demonstrations; existing credentials are never overwritten. */
@Component
@Profile("demo")
class DemoAccounts implements ApplicationRunner {
    private final JdbcTemplate jdbc;
    private final PasswordEncoder encoder;

    DemoAccounts(JdbcTemplate jdbc, PasswordEncoder encoder) {
        this.jdbc = jdbc;
        this.encoder = encoder;
    }

    /**
     * Seeds two demo identities with independently salted hashes on startup.
     *
     * @param args startup arguments, unused
     */
    @Override
    public void run(ApplicationArguments args) {
        seed("00000000-0000-0000-0000-000000000101", "alice");
        seed("00000000-0000-0000-0000-000000000102", "bob");
    }

    private void seed(String id, String username) {
        jdbc.update(
                "INSERT INTO auth.account(id, username, password_hash) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                UUID.fromString(id),
                username,
                encoder.encode("demo-password"));
    }
}
