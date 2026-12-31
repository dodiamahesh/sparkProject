package com.tcs.uts.security;

// [NEW FILE] Input reject કરવા માટેનો એક જ exception
public class MaliciousInputException extends RuntimeException {
    private final int status;

    public MaliciousInputException(String message) { this(400, message); }

    public MaliciousInputException(int status, String message) {
        super(message);
        this.status = status;
    }

    public int status() { return status; }
}
