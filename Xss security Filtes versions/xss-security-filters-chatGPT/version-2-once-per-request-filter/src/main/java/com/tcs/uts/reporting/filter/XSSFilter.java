package com.tcs.uts.reporting.filter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

public class XSSFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(XSSFilter.class);
    private static final List<String> EXCLUDED_PATHS = List.of(
            "/actuator/health",
            "/actuator/info",
            "/v3/api-docs"
    );

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return EXCLUDED_PATHS.stream().anyMatch(path::startsWith);
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain chain) throws ServletException, IOException {

        String contentType = request.getContentType();

        if (contentType != null
                && contentType.toLowerCase().contains(MediaType.MULTIPART_FORM_DATA_VALUE.toLowerCase())) {
            boolean valid = MultipartSecurityValidator.validateAndRespond(request, response);
            if (!valid || response.isCommitted()) {
                return;
            }
            chain.doFilter(request, response);
            return;
        }

        XSSRequestWrapper wrappedRequest = new XSSRequestWrapper(request);

        if (wrappedRequest.hasMaliciousPayload()) {
            log.warn("Blocked request due to XSS/SQLi indicator. method={} uri={}",
                    request.getMethod(), request.getRequestURI());
            writeJsonError(response, HttpServletResponse.SC_BAD_REQUEST,
                    "Request rejected by input security filter.");
            return;
        }

        chain.doFilter(wrappedRequest, response);
    }

    private void writeJsonError(HttpServletResponse response, int status, String message) throws IOException {
        if (response.isCommitted()) {
            return;
        }
        response.setStatus(status);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        String safeMessage = message.replace("\"", "\\\"");
        response.getWriter().write("{\"error\":\"INVALID_INPUT\",\"message\":\"" + safeMessage + "\"}");
    }
}
