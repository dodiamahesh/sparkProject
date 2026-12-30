# XSS Security Filters — Version 1 & Version 2

## Folder Structure
- `version-1-current-final-code/`: Drop-in `javax.servlet.Filter` + `@WebFilter("/*")` + `Part`-based multipart content/magic-byte inspection (`XSSFilter.java`, `XSSRequestWrapper.java`, `MultipartContentInspector.java`).
- `version-2-once-per-request-filter/`: Spring `OncePerRequestFilter` + `FilterRegistrationBean` + `MultipartHttpServletRequest` validation (`XSSFilter.java`, `XSSRequestWrapper.java`, `MultipartSecurityValidator.java`, `SecurityFilterConfig.java`).

Note: For Spring Boot 3.x / Tomcat 10+, update `javax.servlet.*` imports to `jakarta.servlet.*`.
