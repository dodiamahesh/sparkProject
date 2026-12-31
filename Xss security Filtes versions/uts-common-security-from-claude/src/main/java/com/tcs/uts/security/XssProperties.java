package com.tcs.uts.security;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;

// [NEW FILE] દરેક service પોતાની application.yml માંથી settings આપે
@ConfigurationProperties(prefix = "uts.security.xss")
public class XssProperties {
    private int maxBodyBytes = 2 * 1024 * 1024;
    /** key: "POST /reports/template", value: skip કરવાના field names. Server જ નક્કી કરે. */
    private Map<String, Set<String>> skipFields = new HashMap<>();
    private Set<String> allowedExtensions = new HashSet<>(Set.of("pdf", "png", "jpg", "jpeg", "csv", "xlsx", "docx"));

    public int getMaxBodyBytes() { return maxBodyBytes; }
    public void setMaxBodyBytes(int v) { maxBodyBytes = v; }
    public Map<String, Set<String>> getSkipFields() { return skipFields; }
    public void setSkipFields(Map<String, Set<String>> v) { skipFields = v; }
    public Set<String> getAllowedExtensions() { return allowedExtensions; }
    public void setAllowedExtensions(Set<String> v) { allowedExtensions = v; }
}
