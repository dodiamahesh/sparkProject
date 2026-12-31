package com.tcs.uts.security;

import jakarta.servlet.http.Part;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

// [NEW FILE] Multipart નો દરેક part check કરે
public class MultipartValidator {
    private final RequestInspector inspector;
    private final Set<String> allowed;

    private static final Pattern BAD_NAME = Pattern.compile("[\\\\/<>:\"|?*\\x00-\\x1f]");
    // =, @ થી શરૂ, અથવા +/- પછી number સિવાય કંઈ: spreadsheet formula
    private static final Pattern FORMULA =
            Pattern.compile("(?m)(^|,)\\s*\"?\\s*([=@]|[+\\-](?![\\d. ]*(,|\"|\\r|$)))");

    public MultipartValidator(RequestInspector inspector, Set<String> allowed) {
        this.inspector = inspector;
        this.allowed = allowed;
    }

    public void validate(Part part, Set<String> skip) throws IOException {
        String type = String.valueOf(part.getContentType()).toLowerCase(Locale.ROOT);
        String fileName = part.getSubmittedFileName();
        inspector.checkText("part-name", part.getName());

        byte[] data;
        try (InputStream in = part.getInputStream()) {
            data = in.readAllBytes();   // size limit: spring.servlet.multipart.*
        }

        if (type.startsWith("application/json")) {          // @RequestPart JSON
            inspector.checkJson(data, skip);
        } else if (fileName == null) {                      // text field
            if (!skip.contains(part.getName())) {
                inspector.checkText(part.getName(), new String(data, StandardCharsets.UTF_8));
            }
        } else if (!(fileName.isEmpty() && data.length == 0)) {  // file select ન કરી હોય તો છોડો
            validateFile(fileName, data);
        }
    }

    private void validateFile(String name, byte[] data) throws IOException {
        if (name.length() > 150 || BAD_NAME.matcher(name).find()) reject("Invalid file name");
        String ext = name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT);
        if (name.lastIndexOf('.') < 1 || !allowed.contains(ext)) reject("File type not allowed");
        if (data.length == 0) reject("Empty file");

        boolean ok = switch (ext) {
            case "pdf" -> startsWith(data, '%', 'P', 'D', 'F', '-');
            case "png" -> startsWith(data, 0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A);
            case "jpg", "jpeg" -> startsWith(data, 0xFF, 0xD8, 0xFF);
            case "xlsx" -> isOfficeZip(data, "xl/workbook.xml");
            case "docx" -> isOfficeZip(data, "word/document.xml");
            case "csv" -> isSafeCsv(data);
            default -> false;     // નવો type ઉમેરો તો અહીં check પણ લખો
        };
        if (!ok) reject("File content is not allowed");
    }

    private static boolean startsWith(byte[] data, int... magic) {
        if (data.length < magic.length) return false;
        for (int i = 0; i < magic.length; i++) {
            if ((data[i] & 0xFF) != magic[i]) return false;
        }
        return true;
    }

    private static boolean isOfficeZip(byte[] data, String mustHave) throws IOException {
        boolean main = false, types = false;
        int count = 0;
        try (ZipInputStream zip = new ZipInputStream(new ByteArrayInputStream(data))) {
            for (ZipEntry e; (e = zip.getNextEntry()) != null; ) {
                if (++count > 1000) return false;
                String n = e.getName().toLowerCase(Locale.ROOT);
                if (n.endsWith("vbaproject.bin")) return false;   // macro
                main |= n.equals(mustHave);
                types |= n.equals("[content_types].xml");
            }
        }
        return main && types;
    }

    private boolean isSafeCsv(byte[] data) {
        String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data)).toString();
        } catch (CharacterCodingException e) {
            return false;
        }
        if (text.startsWith("\uFEFF")) text = text.substring(1);
        if (text.indexOf('\0') >= 0 || FORMULA.matcher(text).find()) return false;
        inspector.checkText("csv", text);
        return true;
    }

    private static void reject(String message) {
        throw new MaliciousInputException(message);
    }
}
