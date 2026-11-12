package com.danven.ticketbooking.platform.web;

import static org.assertj.core.api.Assertions.*;

import jakarta.servlet.ServletException;

import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.UUID;

class RequestIdFilterTest {
    private final RequestIdFilter filter = new RequestIdFilter();

    @Test
    void preservesValidCorrelationAndClearsThreadContext() throws Exception {
        var request = new MockHttpServletRequest();
        var response = new MockHttpServletResponse();
        request.addHeader("X-Request-ID", "checkout_123");
        filter.doFilter(request, response, (req, res) -> assertThat(MDC.get("requestId")).isEqualTo("checkout_123"));
        assertThat(response.getHeader("X-Request-ID")).isEqualTo("checkout_123");
        assertThat(MDC.get("requestId")).isNull();
    }

    @Test
    void replacesUnsafeInputAndCleansUpAfterFailure() {
        var request = new MockHttpServletRequest();
        var response = new MockHttpServletResponse();
        request.addHeader("X-Request-ID", "untrusted\r\nvalue");
        assertThatThrownBy(
                        () ->
                                filter.doFilter(
                                        request,
                                        response,
                                        (req, res) -> {
                                            throw new ServletException("simulated failure");
                                        }))
                .isInstanceOf(ServletException.class);
        assertThatCode(() -> UUID.fromString(response.getHeader("X-Request-ID"))).doesNotThrowAnyException();
        assertThat(MDC.get("requestId")).isNull();
    }
}
