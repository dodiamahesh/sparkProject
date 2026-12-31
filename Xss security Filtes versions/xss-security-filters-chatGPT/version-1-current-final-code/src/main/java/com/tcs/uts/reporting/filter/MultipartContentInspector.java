package com.tcs.uts.reporting.filter;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import javax.servlet.http.Part;

public final class MultipartContentInspector {

    private static final long MAX_FILE_BYTES = 10L * 1024 * 1024; // 10 MB
    private static final Set<String> ALLOWED_EXTENSIONS = Set.of("pdf", "png", "jpg", "jpeg", "csv");

    private static final byte[] PDF_MAGIC = "%PDF-".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] PNG_MAGIC = new byte[]{(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A};
    private static final byte[] JPG_MAGIC = new byte[]{(byte) 0xFF, (byte) 0xD8, (byte) 0xFF};

    private static final Pattern PDF_ACTIVE_CONTENT =
            Pattern.compile("(?i)(/JavaScript|/JS|/OpenAction|/Launch|/AA|/RichMedia)");
    private static final Pattern HTML_MARKUP_IN_FILE =
            Pattern.compile("(?is)(<\\s*html\\b|<\\s*script\\b|<\\s*iframe\\b|<\\s*svg\\b|onload\\s*=|onerror\\s*=)");
    private static final Pattern CSV_FORMULA_START =
            Pattern.compile("(?m)^[\\s\"'']*(=|\\+|\\-|@|\\t|\\r)");

    private MultipartContentInspector() {
    }

    public static ValidationResult inspectFilePart(Part part) throws IOException {
        String rawName = part.getSubmittedFileName();
        if (rawName == null || rawName.isBlank()) {
            return ValidationResult.fail("Missing file name.");
        }

        if (rawName.indexOf('\0') >= 0 || rawName.contains("..") || rawName.contains("/") || rawName.contains("\\")) {
            return ValidationResult.fail("Invalid or unsafe file name.");
        }

        String lowerName = rawName.toLowerCase(Locale.ROOT);
        if (lowerName.matches(".*\\.(php|jsp|jspx|exe|sh|bat|cmd|ps1|svg|html|htm)(\\.|$).*")) {
            return ValidationResult.fail("Dangerous or double file extension detected.");
        }

        if (part.getSize() <= 0 || part.getSize() > MAX_FILE_BYTES) {
            return ValidationResult.fail("File size is empty or exceeds limit.");
        }

        int dot = lowerName.lastIndexOf('.');
        String ext = dot > -1 ? lowerName.substring(dot + 1) : "";
        if (!ALLOWED_EXTENSIONS.contains(ext)) {
            return ValidationResult.fail("Unsupported file extension.");
        }

        byte[] sample;
        try (InputStream in = part.getInputStream()) {
            sample = in.readNBytes(65536);
        }

        return switch (ext) {
            case "pdf" -> inspectPdf(sample);
            case "png" -> inspectPng(sample);
            case "jpg", "jpeg" -> inspectJpeg(sample);
            case "csv" -> inspectCsv(sample);
            default -> ValidationResult.fail("Unsupported file type.");
        };
    }

    public static ValidationResult inspectFormFieldPart(Part part) throws IOException {
        if (part.getSize() > 256 * 1024) {
            return ValidationResult.fail("Form field too large.");
        }
        String value;
        try (InputStream in = part.getInputStream()) {
            value = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        if (XSSRequestWrapper.isCrossSiteScript(value)) {
            return ValidationResult.fail("Malicious content in multipart field.");
        }
        return ValidationResult.ok();
    }

    private static ValidationResult inspectPdf(byte[] sample) {
        if (!startsWith(sample, PDF_MAGIC)) {
            return ValidationResult.fail("File does not have a valid PDF header.");
        }
        String text = new String(sample, StandardCharsets.ISO_8859_1);
        if (PDF_ACTIVE_CONTENT.matcher(text).find() || HTML_MARKUP_IN_FILE.matcher(text).find()) {
            return ValidationResult.fail("PDF contains active script or HTML payload.");
        }
        return ValidationResult.ok();
    }

    private static ValidationResult inspectPng(byte[] sample) {
        if (!startsWith(sample, PNG_MAGIC)) {
            return ValidationResult.fail("File does not have a valid PNG header.");
        }
        String text = new String(sample, StandardCharsets.ISO_8859_1);
        if (HTML_MARKUP_IN_FILE.matcher(text).find()) {
            return ValidationResult.fail("PNG contains embedded markup/script payload.");
        }
        return ValidationResult.ok();
    }

    private static ValidationResult inspectJpeg(byte[] sample) {
        if (!startsWith(sample, JPG_MAGIC)) {
            return ValidationResult.fail("File does not have a valid JPEG header.");
        }
        String text = new String(sample, StandardCharsets.ISO_8859_1);
        if (HTML_MARKUP_IN_FILE.matcher(text).find()) {
            return ValidationResult.fail("JPEG contains embedded markup/script payload.");
        }
        return ValidationResult.ok();
    }

    private static ValidationResult inspectCsv(byte[] sample) {
        String text = new String(sample, StandardCharsets.UTF_8);
        if (HTML_MARKUP_IN_FILE.matcher(text).find()) {
            return ValidationResult.fail("CSV contains HTML/script markup.");
        }
        if (CSV_FORMULA_START.matcher(text).find()) {
            return ValidationResult.fail("CSV contains formula injection risk.");
        }
        return ValidationResult.ok();
    }

    private static boolean startsWith(byte[] data, byte[] prefix) {
        if (data.length < prefix.length) {
            return false;
        }
        return Arrays.equals(Arrays.copyOf(data, prefix.length), prefix);
    }

    public record ValidationResult(boolean valid, String reason) {
        public static ValidationResult ok() {
            return new ValidationResult(true, "OK");
        }

        public static ValidationResult fail(String reason) {
            return new ValidationResult(false, reason);
        }
    }
}
