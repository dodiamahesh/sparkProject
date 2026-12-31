package com.tcs.uts.reporting.filter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.springframework.http.MediaType;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;

public final class MultipartSecurityValidator {

    private static final Set<String> ALLOWED_EXTENSIONS = Set.of("pdf", "png", "jpg", "jpeg", "csv");
    private static final long MAX_FILE_BYTES = 10L * 1024 * 1024;

    private MultipartSecurityValidator() {
    }

    public static boolean validateAndRespond(HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        if (!(request instanceof MultipartHttpServletRequest multipartRequest)) {
            return true;
        }
        for (Map.Entry<String, MultipartFile> entry : multipartRequest.getFileMap().entrySet()) {
            MultipartFile file = entry.getValue();
            if (file == null || file.isEmpty()) {
                continue;
            }
            String filename = file.getOriginalFilename();
            if (filename == null || filename.isBlank() || filename.contains("..")
                    || filename.contains("/") || filename.contains("\\")) {
                reject(response, HttpServletResponse.SC_BAD_REQUEST, "Invalid multipart file name.");
                return false;
            }
            if (file.getSize() > MAX_FILE_BYTES) {
                reject(response, HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE, "File exceeds size limit.");
                return false;
            }
            int dot = filename.lastIndexOf('.');
            String ext = dot > -1 ? filename.substring(dot + 1).toLowerCase(Locale.ROOT) : "";
            if (!ALLOWED_EXTENSIONS.contains(ext)) {
                reject(response, HttpServletResponse.SC_UNSUPPORTED_MEDIA_TYPE, "Unsupported file type.");
                return false;
            }
        }
        return true;
    }

    private static void reject(HttpServletResponse response, int status, String message) throws IOException {
        if (response.isCommitted()) {
            return;
        }
        response.setStatus(status);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write("{\"error\":\"INVALID_UPLOAD\",\"message\":\"" + message + "\"}");
    }
}
