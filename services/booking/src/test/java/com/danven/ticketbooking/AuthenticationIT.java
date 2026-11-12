package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.context.ActiveProfiles;

import tools.jackson.databind.ObjectMapper;

import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.HttpCookie;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;

import javax.sql.DataSource;

@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AuthenticationIT {
    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired PasswordEncoder encoder;
    @Autowired DataSource dataSource;

    @Test
    void loginRotatesSessionAndLogoutRevokesIt() throws Exception {
        try (var browser = new Browser()) {
            assertThat(browser.get("/api/v1/auth/me").statusCode()).isEqualTo(401);
            String token = browser.csrf();
            String anonymous = browser.session();
            var login = browser.login("alice", "demo-password", token);
            assertThat(login.statusCode()).isEqualTo(200);
            var user = json.readTree(login.body());
            assertThat(user.get("id").asText()).endsWith("0101");
            assertThat(user.get("username").asText()).isEqualTo("alice");
            assertThat(user.size()).isEqualTo(2);
            assertThat(browser.session()).isNotEqualTo(anonymous);
            assertThat(login.headers().allValues("Set-Cookie").toString()).contains("HttpOnly", "SameSite=Lax");
            String authenticated = browser.session();
            String storedId = decodedSession(authenticated);
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT max_inactive_interval FROM auth.spring_session WHERE session_id=?",
                                    Integer.class,
                                    storedId))
                    .isEqualTo(1800);
            byte[] context =
                    jdbc.queryForObject(
                            """
                    SELECT a.attribute_bytes FROM auth.spring_session_attributes a
                    JOIN auth.spring_session s ON s.primary_id=a.session_primary_id
                    WHERE s.session_id=? AND a.attribute_name='SPRING_SECURITY_CONTEXT'
                    """,
                            byte[].class,
                            storedId);
            assertThat(new String(context, java.nio.charset.StandardCharsets.ISO_8859_1))
                    .doesNotContain("{bcrypt}", "demo-password");
            assertThat(browser.get("/api/v1/auth/me").statusCode()).isEqualTo(200);
            assertThat(browser.post("/api/v1/auth/logout", "", null).statusCode()).isEqualTo(403);
            assertThat(browser.post("/api/v1/auth/logout", "", token).statusCode()).isEqualTo(403);
            assertThat(browser.post("/api/v1/auth/logout", "", browser.csrf()).statusCode()).isEqualTo(204);
            assertThat(browser.get("/api/v1/auth/me").statusCode()).isEqualTo(401);
            assertThat(withCookie(authenticated).statusCode()).isEqualTo(401);
            assertThat(withCookie(anonymous).statusCode()).isEqualTo(401);
        }
    }

    @Test
    void rejectsBadCredentialsAndCsrfWithoutRedirects() throws Exception {
        try (var browser = new Browser()) {
            assertThat(browser.login("alice", "demo-password", null).statusCode()).isEqualTo(403);
            assertThat(browser.login("alice", "demo-password", "invalid").statusCode()).isEqualTo(403);
            var wrong = browser.login("alice", "wrong", browser.csrf());
            var absent = browser.login("nobody", "wrong", browser.csrf());
            assertThat(wrong.statusCode()).isEqualTo(401);
            assertThat(absent.statusCode()).isEqualTo(401);
            assertThat(wrong.body()).isEqualTo(absent.body());
            assertThat(wrong.headers().firstValue("Location")).isEmpty();
            assertThat(wrong.headers().firstValue("X-Request-ID")).isPresent();
            assertThat(wrong.headers().firstValue("Content-Type").orElseThrow()).startsWith("application/problem+json");
            assertThat(browser.get("/api/v1/auth/me").statusCode()).isEqualTo(401);
        }
    }

    @Test
    void accountsAreHashedAndSeparateBrowserSessionsHaveSeparateOwners() throws Exception {
        String hash =
                jdbc.queryForObject("SELECT password_hash FROM auth.account WHERE username='alice'", String.class);
        assertThat(hash).startsWith("{bcrypt}").isNotEqualTo("demo-password");
        assertThat(encoder.matches("demo-password", hash)).isTrue();
        try (var alice = new Browser();
                var bob = new Browser()) {
            assertThat(alice.login("alice", "demo-password", alice.csrf()).statusCode()).isEqualTo(200);
            assertThat(bob.login("bob", "demo-password", bob.csrf()).statusCode()).isEqualTo(200);
            assertThat(json.readTree(alice.get("/api/v1/auth/me").body()).get("id").asText()).endsWith("0101");
            assertThat(json.readTree(bob.get("/api/v1/auth/me").body()).get("id").asText()).endsWith("0102");
        }
    }

    @Test
    void disabledAccountCannotLogin() throws Exception {
        var id = java.util.UUID.randomUUID();
        jdbc.update(
                "INSERT INTO auth.account(id, username, password_hash, enabled) VALUES (?, 'disabled_user', ?, false)",
                id,
                encoder.encode("demo-password"));
        try (var browser = new Browser()) {
            var response = browser.login("disabled_user", "demo-password", browser.csrf());
            assertThat(response.statusCode()).isEqualTo(401);
            assertThat(response.body()).contains("Invalid credentials");
            assertThat(browser.get("/api/v1/auth/me").statusCode()).isEqualTo(401);
        } finally {
            jdbc.update("DELETE FROM auth.account WHERE id=?", id);
        }
    }

    @Test
    void expiredSessionIsRejectedEvenBeforeCleanupDeletesItsRow() throws Exception {
        try (var browser = new Browser()) {
            assertThat(browser.login("alice", "demo-password", browser.csrf()).statusCode()).isEqualTo(200);
            // Expire only this browser's persisted session, without waiting for the cleanup job.
            String sessionId = decodedSession(browser.session());
            assertThat(
                            jdbc.update(
                                    "UPDATE auth.spring_session SET last_access_time=0, expiry_time=0 WHERE session_id=?",
                                    sessionId))
                    .isEqualTo(1);
            assertThat(browser.get("/api/v1/auth/me").statusCode()).isEqualTo(401);
        }
    }

    @Test
    void secondApplicationInstanceReadsAndRevokesTheSameSession() throws Exception {
        try (var browser = new Browser();
                var connection = dataSource.getConnection()) {
            assertThat(browser.login("alice", "demo-password", browser.csrf()).statusCode()).isEqualTo(200);
            String cookie = browser.session();
            var application = new SpringApplication(TicketBookingApplication.class);
            application.setDefaultProperties(Map.of("server.port", "0"));
            try (var second =
                    application.run(
                            "--spring.profiles.active=demo",
                            "--server.port=0",
                            "--spring.datasource.url=" + connection.getMetaData().getURL(),
                            "--spring.datasource.username=" + connection.getMetaData().getUserName(),
                            "--spring.datasource.password=test")) {
                int secondPort = ((WebServerApplicationContext) second).getWebServer().getPort();
                browser.targetPort = secondPort;
                var me = browser.get("/api/v1/auth/me");
                assertThat(me.statusCode()).isEqualTo(200);
                assertThat(json.readTree(me.body()).get("username").asText()).isEqualTo("alice");
                assertThat(browser.post("/api/v1/auth/logout", "", browser.csrf()).statusCode()).isEqualTo(204);
                assertThat(withCookie(cookie).statusCode()).isEqualTo(401);
            }
        }
    }

    private String decodedSession(String cookie) {
        return new String(java.util.Base64.getDecoder().decode(cookie), java.nio.charset.StandardCharsets.UTF_8);
    }

    private HttpResponse<String> withCookie(String cookie) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            return client.send(
                    HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/auth/me"))
                            .header("Cookie", "SESSION=" + cookie)
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }
    }

    private final class Browser implements AutoCloseable {
        final CookieManager cookies = new CookieManager(null, CookiePolicy.ACCEPT_ALL);
        final HttpClient client = HttpClient.newBuilder().cookieHandler(cookies).build();
        int targetPort = port;

        HttpResponse<String> get(String path) throws Exception {
            return client.send(HttpRequest.newBuilder(uri(path)).GET().build(), HttpResponse.BodyHandlers.ofString());
        }

        String csrf() throws Exception {
            var response = get("/api/v1/auth/csrf");
            assertThat(response.statusCode()).isEqualTo(200);
            return json.readTree(response.body()).get("token").asText();
        }

        String session() {
            return cookies.getCookieStore().getCookies().stream()
                    .filter(c -> c.getName().equals("SESSION"))
                    .map(HttpCookie::getValue)
                    .findFirst()
                    .orElseThrow();
        }

        HttpResponse<String> login(String username, String password, String csrf) throws Exception {
            return post("/api/v1/auth/login", "username=" + username + "&password=" + password, csrf);
        }

        HttpResponse<String> post(String path, String body, String csrf) throws Exception {
            var request = HttpRequest.newBuilder(uri(path)).header("Content-Type", "application/x-www-form-urlencoded");
            if (csrf != null) {
                request.header("X-CSRF-TOKEN", csrf);
            }
            return client.send(
                    request.POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        URI uri(String path) {
            return URI.create("http://localhost:" + targetPort + path);
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
