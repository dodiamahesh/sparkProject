package com.tcs.uts.security;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.UUID;

// [NEW FILE] Filter check કરે, save આ કરે. Upload service માંથી call કરો.
public final class SafeFileStorage {
    private SafeFileStorage() {}

    /** originalName filter માં validate થઈ ચૂક્યું હોવું જોઈએ. */
    public static String store(InputStream content, String originalName, Path dir) throws IOException {
        String ext = originalName.substring(originalName.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT);
        if (!ext.matches("[a-z0-9]{1,5}")) throw new MaliciousInputException("Invalid file name");
        Files.createDirectories(dir);
        String name = UUID.randomUUID() + "." + ext;   // user નું નામ disk પર નહીં
        Files.copy(content, dir.resolve(name));
        return name;
    }
}
