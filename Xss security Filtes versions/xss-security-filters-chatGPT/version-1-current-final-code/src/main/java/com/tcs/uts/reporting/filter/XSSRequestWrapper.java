package com.tcs.uts.reporting.filter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.servlet.ReadListener;
import javax.servlet.ServletInputStream;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletRequestWrapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class XSSRequestWrapper extends HttpServletRequestWrapper {

    private static final Logger logger = LoggerFactory.getLogger(XSSRequestWrapper.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_BODY_BYTES = 2 * 1024 * 1024; // 2 MB

    private static final List<Pattern> XSS_PATTERNS = List.of(
            Pattern.compile("(?is)<\\s*script\\b[^>]*>.*?<\\s*/\\s*script\\s*>"),
            Pattern.compile("(?i)<\\s*(iframe|object|embed|svg|math|link|meta)\\b"),
            Pattern.compile("(?i)\\bon[a-z]+\\s*="),
            Pattern.compile("(?i)(javascript|vbscript|data)\\s*:"),
            Pattern.compile("(?i)expression\\s*\\(")
    );

    private static final List<Pattern> SQLI_PATTERNS = List.of(
            Pattern.compile("(?i)\\bunion\\s+(all\\s+)?select\\b"),
            Pattern.compile("(?i)\\b(drop|truncate|alter)\\s+(table|database|schema)\\b"),
            Pattern.compile("(?i)\\b(insert\\s+into|delete\\s+from|update\\s+\\w+\\s+set)\\b"),
            Pattern.compile("(?i)(--|/\\*.*?\\*/|;\\s*shutdown)"),
            Pattern.compile("(?i)\\bxp_\\w+")
    );

    private final byte[] cachedBody;
    private final boolean bodyTruncated;
    private final boolean maliciousPayload;

    public XSSRequestWrapper(HttpServletRequest request) throws IOException {
        super(request);
        BodyCapture capture = readBounded(request.getInputStream(), MAX_BODY_BYTES);
        this.cachedBody = capture.bytes;
        this.bodyTruncated = capture.truncated;
        this.maliciousPayload = evaluateSecurity();
    }

    public boolean hasMaliciousPayload() {
        return maliciousPayload;
    }

    private BodyCapture readBounded(InputStream in, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int n;
        boolean truncated = false;
        while ((n = in.read(buf)) != -1) {
            int rem = maxBytes - out.size();
            if (rem <= 0) {
                truncated = true;
                break;
            }
            out.write(buf, 0, Math.min(n, rem));
        }
        return new BodyCapture(out.toByteArray(), truncated);
    }

    private boolean evaluateSecurity() {
        Set<String> skipFields = new HashSet<>();

        if (hasMaliciousHeaders(skipFields)) {
            return true;
        }
        if (hasMaliciousParameters(skipFields)) {
            return true;
        }
        if (cachedBody.length == 0) {
            return false;
        }

        String body = new String(cachedBody, StandardCharsets.UTF_8);
        try {
            JsonNode root = MAPPER.readTree(body);
            collectSkipFields(root, skipFields);
            return scanJsonNode(root, skipFields);
        } catch (IOException ex) {
            return !bodyTruncated && matchesThreatPatterns(body);
        }
    }

    private boolean hasMaliciousHeaders(Set<String> skipFields) {
        Enumeration<String> names = getHeaderNames();
        if (names == null) {
            return false;
        }
        for (String name : Collections.list(names)) {
            if ("authorization".equalsIgnoreCase(name) || "cookie".equalsIgnoreCase(name)) {
                continue;
            }
            if (!skipFields.contains(name) && matchesThreatPatterns(getHeader(name))) {
                return true;
            }
        }
        return false;
    }

    private boolean hasMaliciousParameters(Set<String> skipFields) {
        Map<String, String[]> params = super.getParameterMap();
        for (Map.Entry<String, String[]> entry : params.entrySet()) {
            if (skipFields.contains(entry.getKey())) {
                continue;
            }
            String[] values = entry.getValue();
            if (values == null) {
                continue;
            }
            for (String val : values) {
                if (matchesThreatPatterns(val)) {
                    return true;
                }
            }
        }
        return false;
    }

    private void collectSkipFields(JsonNode node, Set<String> skipFields) {
        if (node.isObject()) {
            JsonNode skipNode = node.get("fieldsToSkip");
            if (skipNode != null && skipNode.isTextual()) {
                for (String token : skipNode.asText().split("\\s*,\\s*")) {
                    if (!token.isBlank()) {
                        skipFields.add(token.trim());
                    }
                }
            }
            node.fields().forEachRemaining(e -> collectSkipFields(e.getValue(), skipFields));
        } else if (node.isArray()) {
            for (JsonNode child : node) {
                collectSkipFields(child, skipFields);
            }
        }
    }

    private boolean scanJsonNode(JsonNode node, Set<String> skipFields) {
        if (node.isObject()) {
            Iterator<Map.Entry<String, JsonNode>> it = node.fields();
            while (it.hasNext()) {
                Map.Entry<String, JsonNode> entry = it.next();
                if (skipFields.contains(entry.getKey())) {
                    continue;
                }
                if (scanJsonNode(entry.getValue(), skipFields)) {
                    return true;
                }
            }
        } else if (node.isArray()) {
            for (JsonNode item : node) {
                if (scanJsonNode(item, skipFields)) {
                    return true;
                }
            }
        } else if (node.isTextual()) {
            return matchesThreatPatterns(node.asText());
        }
        return false;
    }

    public static boolean isCrossSiteScript(String input) {
        return matchesThreatPatterns(input);
    }

    private static boolean matchesThreatPatterns(String input) {
        if (input == null || input.isBlank()) {
            return false;
        }
        for (Pattern p : XSS_PATTERNS) {
            if (p.matcher(input).find()) {
                return true;
            }
        }
        for (Pattern p : SQLI_PATTERNS) {
            if (p.matcher(input).find()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String getParameter(String name) {
        String[] values = getParameterValues(name);
        return (values != null && values.length > 0) ? values[0] : null;
    }

    @Override
    public Map<String, String[]> getParameterMap() {
        Map<String, String[]> original = super.getParameterMap();
        Map<String, String[]> copy = new LinkedHashMap<>();
        for (Map.Entry<String, String[]> entry : original.entrySet()) {
            String[] vals = entry.getValue();
            if (vals == null) {
                copy.put(entry.getKey(), null);
            } else {
                String[] encoded = new String[vals.length];
                for (int i = 0; i < vals.length; i++) {
                    encoded[i] = escapeHtml(vals[i]);
                }
                copy.put(entry.getKey(), encoded);
            }
        }
        return Collections.unmodifiableMap(copy);
    }

    @Override
    public String[] getParameterValues(String parameter) {
        String[] values = super.getParameterValues(parameter);
        if (values == null) {
            return null;
        }
        String[] encoded = new String[values.length];
        for (int i = 0; i < values.length; i++) {
            encoded[i] = escapeHtml(values[i]);
        }
        return encoded;
    }

    private String escapeHtml(String input) {
        if (input == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder(input.length() + 16);
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            switch (c) {
                case '&' -> sb.append("&amp;");
                case '<' -> sb.append("&lt;");
                case '>' -> sb.append("&gt;");
                case '"' -> sb.append("&quot;");
                case '\'' -> sb.append("&#x27;");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    @Override
    public ServletInputStream getInputStream() {
        ByteArrayInputStream bais = new ByteArrayInputStream(cachedBody);
        return new ServletInputStream() {
            @Override
            public int read() {
                return bais.read();
            }

            @Override
            public boolean isFinished() {
                return bais.available() == 0;
            }

            @Override
            public boolean isReady() {
                return true;
            }

            @Override
            public void setReadListener(ReadListener readListener) {
                logger.debug("setReadListener called on cached ServletInputStream");
            }
        };
    }

    @Override
    public BufferedReader getReader() {
        return new BufferedReader(new InputStreamReader(getInputStream(), StandardCharsets.UTF_8));
    }

    private record BodyCapture(byte[] bytes, boolean truncated) { }
}
