package com.tcs.uts.security;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// [NEW FILE] Text અને JSON check કરવાનો એક જ logic (body, params, multipart બધા માટે)
public class RequestInspector {
    private static final Logger log = LoggerFactory.getLogger(RequestInspector.class);

    private final ObjectMapper mapper = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    public void checkText(String field, String value) {
        if (InputThreatDetector.isMalicious(value)) {
            // value log નથી કરતા: personal data અને log injection ટાળવા
            log.warn("Rejected input in field '{}'", safe(field));
            throw new MaliciousInputException("Malicious Data Found. Please Correct Your Data.");
        }
    }

    public void checkJson(byte[] body, Set<String> skip) {
        JsonNode root;
        try {
            root = mapper.readTree(body);
        } catch (IOException e) {
            throw new MaliciousInputException("Invalid JSON");   // fail closed
        }
        walk("$", root, skip);
    }

    private void walk(String name, JsonNode node, Set<String> skip) {
        if (node.isTextual()) {
            checkText(name, node.asText());
        } else if (node.isObject()) {
            node.fields().forEachRemaining(e -> {
                checkText("key", e.getKey());
                if (!skip.contains(e.getKey())) walk(e.getKey(), e.getValue(), skip);
            });
        } else if (node.isArray()) {
            node.forEach(child -> walk(name, child, skip));
        }
    }

    private static String safe(String s) {
        String clean = String.valueOf(s).replaceAll("[^A-Za-z0-9_.$-]", "_");
        return clean.length() > 60 ? clean.substring(0, 60) : clean;
    }
}
