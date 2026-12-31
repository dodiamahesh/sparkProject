package com.tcs.uts.security;

import java.util.List;
import java.util.regex.Pattern;

// [NEW FILE] જૂના ~26 regex ની જગ્યાએ. Patterns એક જ વાર compile થાય.
public final class InputThreatDetector {
    private InputThreatDetector() {}

    private static final int FLAGS = Pattern.CASE_INSENSITIVE;

    private static final List<Pattern> PATTERNS = List.of(
            // HTML tag ની શરૂઆત
            Pattern.compile("<[a-z/!?]", FLAGS),
            // Encoded '<' + tag
            Pattern.compile("(&lt;|&#0*60;?|&#x0*3c;?|%3c)[a-z/!?]", FLAGS),
            // Attribute માંથી બહાર નીકળીને event handler
            Pattern.compile("[\"'`]\\s*/?\\s*on[a-z]+\\s*=", FLAGS),
            // SQL: ફક્ત સ્પષ્ટ attack shapes (મુખ્ય protection PreparedStatement છે)
            Pattern.compile("\\bunion\\s+(all\\s+)?select\\b", FLAGS),
            Pattern.compile("'\\s*(or|and)\\s+'?\\w+'?\\s*=\\s*'?\\w+", FLAGS),
            Pattern.compile("['\\d]\\s*;\\s*(drop|delete|insert|update|alter|truncate)\\s+(table|from|into|\\w+\\s+set)\\b", FLAGS),
            Pattern.compile("\\bexec(\\s|\\+)+(s|x)p_\\w+", FLAGS));

    private static final Pattern SCRIPT_URL =
            Pattern.compile("^(javascript:|vbscript:|data:text/html)", FLAGS);
    private static final Pattern CONTROL_AND_SPACE = Pattern.compile("[\\x00-\\x20]+");

    public static boolean isMalicious(String value) {
        if (value == null || value.isEmpty()) return false;
        for (Pattern p : PATTERNS) {
            if (p.matcher(value).find()) return true;
        }
        // "java\tscript:" જેવી રીત પકડવા માટે space/control chars કાઢીને check
        return SCRIPT_URL.matcher(CONTROL_AND_SPACE.matcher(value).replaceAll("")).find();
    }
}
