package com.tcs.uts.security;

import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

// [CHANGED] હવે ફક્ત body cache કરે છે. Check filter માં થાય છે, data બદલાતો નથી.
public class XSSRequestWrapper extends HttpServletRequestWrapper {
    private final byte[] body;

    public XSSRequestWrapper(HttpServletRequest request, byte[] body) {
        super(request);
        this.body = body;
    }

    @Override
    public ServletInputStream getInputStream() {
        // [NEW] દર વખતે નવો stream: બીજી વાર વાંચો તો પણ body મળે
        ByteArrayInputStream in = new ByteArrayInputStream(body);
        return new ServletInputStream() {
            @Override public int read() { return in.read(); }
            @Override public int read(byte[] b, int off, int len) { return in.read(b, off, len); }
            @Override public boolean isFinished() { return in.available() == 0; }
            @Override public boolean isReady() { return true; }
            @Override public void setReadListener(ReadListener listener) {
                throw new UnsupportedOperationException("Async read is not supported");
            }
        };
    }

    @Override
    public BufferedReader getReader() {   // [NEW]
        String enc = getCharacterEncoding();
        Charset cs = enc != null ? Charset.forName(enc) : StandardCharsets.UTF_8;
        return new BufferedReader(new InputStreamReader(getInputStream(), cs));
    }
}
