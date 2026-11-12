package com.danven.ticketbooking.auth;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.SecurityFilterChain;

import tools.jackson.databind.ObjectMapper;

import java.io.IOException;

/** Cookie-based API authentication; CSRF and session fixation protection remain enabled. */
@Configuration(proxyBeanMethods = false)
class SecurityConfig {
    @Bean
    PasswordEncoder passwordEncoder() {
        return PasswordEncoderFactories.createDelegatingPasswordEncoder();
    }

    /**
     * Configures form-encoded login with JSON responses and shared server-side sessions.
     *
     * @param http framework security builder
     * @param json application JSON serializer
     * @return API security chain, allowing public catalog GETs and health probes
     * @throws Exception if the security chain cannot be built
     */
    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http, ObjectMapper json) throws Exception {
        http.authorizeHttpRequests(
                        rules ->
                                rules.dispatcherTypeMatchers(DispatcherType.ERROR)
                                        .permitAll()
                                        .requestMatchers(
                                                HttpMethod.GET,
                                                "/api/v1/events",
                                                "/api/v1/events/**",
                                                "/api/v1/auth/csrf",
                                                "/actuator/health",
                                                "/actuator/health/**")
                                        .permitAll()
                                        .anyRequest()
                                        .authenticated())
                .requestCache(cache -> cache.disable())
                .exceptionHandling(
                        errors ->
                                errors.authenticationEntryPoint(
                                                (request, response, error) ->
                                                        problem(response, 401, "Authentication required"))
                                        .accessDeniedHandler(
                                                (request, response, error) ->
                                                        problem(response, 403, "Request forbidden")))
                .formLogin(
                        login ->
                                login.loginPage("/api/v1/auth/login")
                                        .loginProcessingUrl("/api/v1/auth/login")
                                        .permitAll()
                                        .successHandler(
                                                (request, response, authentication) -> {
                                                    response.setContentType("application/json");
                                                    json.writeValue(
                                                            response.getWriter(),
                                                            CurrentUserResponse.from(
                                                                    (AccountPrincipal) authentication.getPrincipal()));
                                                })
                                        .failureHandler(
                                                (request, response, error) ->
                                                        problem(response, 401, "Invalid credentials")))
                .logout(
                        logout ->
                                logout.logoutUrl("/api/v1/auth/logout")
                                        .deleteCookies("SESSION")
                                        .logoutSuccessHandler(
                                                (request, response, authentication) -> response.setStatus(204)));
        return http.build();
    }

    private static void problem(HttpServletResponse response, int status, String title) throws IOException {
        response.setStatus(status);
        response.setContentType("application/problem+json");
        response.setHeader("Cache-Control", "no-store");
        response.getWriter().write("{\"type\":\"about:blank\",\"status\":" + status + ",\"title\":\"" + title + "\"}");
    }
}
