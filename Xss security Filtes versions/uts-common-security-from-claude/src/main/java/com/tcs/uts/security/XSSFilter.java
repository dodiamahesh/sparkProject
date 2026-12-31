package com.tcs.uts.security;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.Part;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;

// [CHANGED] બધી request અહીંથી પસાર થાય. Registration XssAutoConfiguration કરે છે.
public class XSSFilter implements Filter {
    private final XssProperties props;
    private final RequestInspector inspector;
    private final MultipartValidator multipart;

    public XSSFilter(XssProperties props) {
        this.props = props;
        this.inspector = new RequestInspector();
        this.multipart = new MultipartValidator(inspector, props.getAllowedExtensions());
    }

    @Override
    public void doFilter(ServletRequest req, ServletResponse res, FilterChain chain)
            throws IOException, ServletException {
        HttpServletRequest request = (HttpServletRequest) req;
        HttpServletResponse response = (HttpServletResponse) res;
        HttpServletRequest forward;
        try {
            forward = inspect(request);
        } catch (MaliciousInputException e) {           // [NEW] સીધો 400 JSON
            response.setStatus(e.status());
            response.setContentType("application/json");
            response.setCharacterEncoding("UTF-8");
            response.getWriter().write("{\"error\":\"" + e.getMessage() + "\"}");
            return;
        }
        chain.doFilter(forward, response);   // try ની બહાર: app ના errors અહીં ન પકડાય
    }

    private HttpServletRequest inspect(HttpServletRequest request) throws IOException, ServletException {
        String path = request.getRequestURI().substring(request.getContextPath().length());
        // [CHANGED] skip list server config માંથી, request body માંથી નહીં
        Set<String> skip = props.getSkipFields().getOrDefault(request.getMethod() + " " + path, Set.of());
        String type = String.valueOf(request.getContentType()).toLowerCase(Locale.ROOT);

        if (type.startsWith("multipart/")) {                     // [NEW]
            try {
                for (Part part : request.getParts()) multipart.validate(part, skip);
            } catch (IllegalStateException e) {
                throw new MaliciousInputException(413, "Upload too large");
            } catch (ServletException e) {
                throw new MaliciousInputException("Invalid multipart request");
            }
            checkParameters(request, skip);                      // query string
            return request;
        }

        checkParameters(request, skip);                          // [NEW]

        // form data: container parameters તરીકે વાંચી ચૂક્યું છે
        if (type.startsWith("application/x-www-form-urlencoded")) return request;

        int max = props.getMaxBodyBytes();
        byte[] body = request.getInputStream().readNBytes(max + 1);
        if (body.length > max) throw new MaliciousInputException(413, "Request too large");

        if (body.length > 0) {
            if (type.contains("json")) {
                inspector.checkJson(body, skip);
            } else {
                Charset cs = request.getCharacterEncoding() != null
                        ? Charset.forName(request.getCharacterEncoding()) : StandardCharsets.UTF_8;
                inspector.checkText("body", new String(body, cs));
            }
        }
        return new XSSRequestWrapper(request, body);
    }

    private void checkParameters(HttpServletRequest request, Set<String> skip) {
        request.getParameterMap().forEach((name, values) -> {
            inspector.checkText("param-name", name);
            if (skip.contains(name)) return;
            for (String value : values) inspector.checkText(name, value);
        });
    }
}
