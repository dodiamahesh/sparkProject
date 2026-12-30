package com.tcs.uts.reporting.filter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Locale;
import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.annotation.WebFilter;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.Part;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@WebFilter("/*")
public class XSSFilter implements Filter {

    private static final Logger logger = LoggerFactory.getLogger(XSSFilter.class);
    private static final int MAX_PARTS = 10;

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {

        HttpServletRequest httpRequest = (HttpServletRequest) request;
        HttpServletResponse httpResponse = (HttpServletResponse) response;

        String contentType = httpRequest.getContentType();
        if (contentType != null && contentType.toLowerCase(Locale.ROOT).contains("multipart/form-data")) {
            if (!validateMultipartRequest(httpRequest, httpResponse)) {
                return;
            }
            // Multipart stream is NOT passed to XSSRequestWrapper so boundary/binary parts are not corrupted
            chain.doFilter(httpRequest, httpResponse);
            return;
        }

        XSSRequestWrapper wrappedRequest = new XSSRequestWrapper(httpRequest);
        if (wrappedRequest.hasMaliciousPayload()) {
            logger.warn("Blocked potentially malicious request on URI={}", httpRequest.getRequestURI());
            sendJsonError(httpResponse, HttpServletResponse.SC_BAD_REQUEST,
                    "Malicious Data Found. Please Correct Your Data.");
            return;
        }

        chain.doFilter(wrappedRequest, httpResponse);
    }

    private boolean validateMultipartRequest(HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        Collection<Part> parts;
        try {
            parts = request.getParts();
        } catch (Exception ex) {
            logger.error("Failed to parse multipart parts for URI={}", request.getRequestURI(), ex);
            sendJsonError(response, HttpServletResponse.SC_BAD_REQUEST, "Invalid multipart request.");
            return false;
        }

        if (parts == null || parts.isEmpty()) {
            sendJsonError(response, HttpServletResponse.SC_BAD_REQUEST, "Empty multipart request.");
            return false;
        }

        if (parts.size() > MAX_PARTS) {
            sendJsonError(response, HttpServletResponse.SC_BAD_REQUEST, "Too many multipart parts.");
            return false;
        }

        for (Part part : parts) {
            String submittedName = part.getSubmittedFileName();
            if (submittedName != null) {
                MultipartContentInspector.ValidationResult result = MultipartContentInspector.inspectFilePart(part);
                if (!result.valid()) {
                    logger.error("Multipart file rejected. file={} reason={}", submittedName, result.reason());
                    sendJsonError(response, HttpServletResponse.SC_UNSUPPORTED_MEDIA_TYPE, result.reason());
                    return false;
                }
            } else {
                MultipartContentInspector.ValidationResult fieldResult =
                        MultipartContentInspector.inspectFormFieldPart(part);
                if (!fieldResult.valid()) {
                    logger.error("Multipart form field rejected. field={} reason={}",
                            part.getName(), fieldResult.reason());
                    sendJsonError(response, HttpServletResponse.SC_BAD_REQUEST, fieldResult.reason());
                    return false;
                }
            }
        }
        return true;
    }

    private void sendJsonError(HttpServletResponse response, int status, String message) throws IOException {
        if (response.isCommitted()) {
            return;
        }
        response.setStatus(status);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType("application/json");
        String escaped = message.replace("\\", "\\\\").replace("\"", "\\\"");
        response.getWriter().write("{\"error\":\"SECURITY_VALIDATION_FAILED\",\"message\":\"" + escaped + "\"}");
    }
}
