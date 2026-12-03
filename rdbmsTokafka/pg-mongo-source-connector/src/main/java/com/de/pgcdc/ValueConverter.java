package com.de.pgcdc;

import com.de.pgcdc.TypeRegistry.Kind;
import com.de.pgcdc.TypeRegistry.TypeInfo;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Turns the TEXT form of a PostgreSQL value (as pgoutput and "col::text" give it) into a BSON value:
 * <pre>
 *   int2/int4 -> Int32       int8 -> Int64          float -> Double        numeric -> Decimal128
 *   bool -> Boolean          date/timestamp(tz) -> Date (UTC millis)       json/jsonb -> document/array
 *   bytea -> Binary          arrays -> Array        everything else -> String
 * </pre>
 * A value that cannot be converted (out of range, 'infinity', BC dates ...) is kept as a String, so a row is
 * never lost because of one strange value.
 */
public class ValueConverter {

    private static final Logger log = LoggerFactory.getLogger(ValueConverter.class);

    /** Type forced by rdbms_column_mapping.target_type (AUTO = from the column type). */
    public enum Target { AUTO, STRING, INT, LONG, DOUBLE, DECIMAL, DATE, BOOL, JSON, OBJECTID }

    private static final DateTimeFormatter LOCAL_DATE_TIME = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
            .toFormatter(Locale.ROOT);

    private final TypeRegistry types;
    private final ZoneId localZone;
    private final Set<String> warned = ConcurrentHashMap.newKeySet();

    public ValueConverter(TypeRegistry types, ZoneId localZone) {
        this.types = types;
        this.localZone = localZone;
    }

    public BsonValue convert(int typeOid, String text, Target target) {
        if (text == null) {
            return BsonNull.VALUE;
        }
        TypeInfo type = types.resolve(typeOid);
        try {
            if (target != null && target != Target.AUTO) {
                return convertTo(target, text);
            }
            return convertKind(type, text);
        } catch (RuntimeException e) {
            String warnKey = type.name() + "/" + target;
            if (warned.add(warnKey)) {
                log.warn("Value of type {} could not be converted ({}), kept as string. Example: '{}'. (logged once)",
                        type.name(), e.getMessage(), text.length() > 60 ? text.substring(0, 60) + "..." : text);
            }
            return new BsonString(text);
        }
    }

    private BsonValue convertKind(TypeInfo type, String text) {
        return switch (type.kind()) {
            case INT32 -> toInt(text);
            case INT64 -> new BsonInt64(Long.parseLong(text));
            case DOUBLE -> new BsonDouble(Double.parseDouble(text));
            case DECIMAL -> new BsonDecimal128(Decimal128.parse(text));
            case BOOL -> BsonBoolean.valueOf(parseBool(text));
            case DATE -> new BsonDateTime(LocalDate.parse(text).atStartOfDay(localZone).toInstant().toEpochMilli());
            case TIMESTAMP -> new BsonDateTime(parseLocalDateTime(text));
            case TIMESTAMPTZ -> new BsonDateTime(parseOffsetDateTime(text));
            case JSON -> parseJson(text);
            case BYTES -> parseBytea(text);
            case ARRAY -> {
                TypeInfo element = types.resolve(type.elementOid());
                // one bad element keeps only that element as string, the array stays an array
                yield PgArrayParser.parse(text, value -> convertElement(element, value));
            }
            case STRING -> new BsonString(text);
        };
    }

    private BsonValue convertElement(TypeInfo element, String text) {
        if (text == null) {
            return BsonNull.VALUE;
        }
        try {
            return convertKind(element, text);
        } catch (RuntimeException e) {
            return new BsonString(text);
        }
    }

    private BsonValue convertTo(Target target, String text) {
        return switch (target) {
            case STRING, AUTO -> new BsonString(text);
            case INT -> toInt(text);
            case LONG -> new BsonInt64(Long.parseLong(text.trim()));
            case DOUBLE -> new BsonDouble(Double.parseDouble(text.trim()));
            case DECIMAL -> new BsonDecimal128(Decimal128.parse(text.trim()));
            case BOOL -> BsonBoolean.valueOf(parseBool(text));
            case DATE -> new BsonDateTime(parseAnyDate(text.trim()));
            case JSON -> parseJson(text);
            case OBJECTID -> new BsonObjectId(new ObjectId(text.trim()));
        };
    }

    private static BsonValue toInt(String text) {
        long value = Long.parseLong(text.trim());
        return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE ? new BsonInt32((int) value) : new BsonInt64(value);
    }

    private static boolean parseBool(String text) {
        String t = text.trim().toLowerCase(Locale.ROOT);
        return switch (t) {
            case "t", "true", "y", "yes", "on", "1" -> true;
            case "f", "false", "n", "no", "off", "0" -> false;
            default -> throw new IllegalArgumentException("not a boolean");
        };
    }

    /** "2026-11-25 10:15:30.123456" in the configured zone (timestamp without time zone). */
    long parseLocalDateTime(String text) {
        return LocalDateTime.parse(text, LOCAL_DATE_TIME).atZone(localZone).toInstant().toEpochMilli();
    }

    /** "2026-11-25 10:15:30.123+05:30" / "+00" / "+05:53:28" (timestamp with time zone, DateStyle ISO). */
    static long parseOffsetDateTime(String text) {
        int sign = Math.max(text.lastIndexOf('+'), text.lastIndexOf('-'));
        if (sign < 19) {
            throw new IllegalArgumentException("no time zone offset");
        }
        LocalDateTime local = LocalDateTime.parse(text.substring(0, sign), LOCAL_DATE_TIME);
        return local.toInstant(ZoneOffset.of(text.substring(sign))).toEpochMilli();
    }

    private long parseAnyDate(String text) {
        if (text.length() == 10) {
            return LocalDate.parse(text).atStartOfDay(localZone).toInstant().toEpochMilli();
        }
        try {
            return parseOffsetDateTime(text);
        } catch (RuntimeException e) {
            return parseLocalDateTime(text);
        }
    }

    /** Any JSON value (object, array, string, number, true/false/null). */
    static BsonValue parseJson(String text) {
        return BsonDocument.parse("{\"v\": " + text + "}").get("v");
    }

    /** bytea in hex output format: \x48656c6c6f */
    static BsonValue parseBytea(String text) {
        if (!text.startsWith("\\x")) {
            throw new IllegalArgumentException("bytea is not in hex format (bytea_output)");
        }
        return new BsonBinary(HexFormat.of().parseHex(text, 2, text.length()));
    }

    /** Parser of the PostgreSQL array text form: {1,2,NULL}, {"a b","c\"d"}, {{1,2},{3,4}}, [0:1]={1,2}. */
    static final class PgArrayParser {
        private final String text;
        private final Function<String, BsonValue> element;
        private int pos;

        private PgArrayParser(String text, Function<String, BsonValue> element) {
            this.text = text;
            this.element = element;
        }

        static BsonArray parse(String text, Function<String, BsonValue> element) {
            PgArrayParser parser = new PgArrayParser(text, element);
            if (text.startsWith("[")) {
                parser.pos = text.indexOf('=') + 1; // dimension decoration
            }
            return parser.level();
        }

        private BsonArray level() {
            expect('{');
            BsonArray array = new BsonArray();
            skipSpaces();
            if (peek() == '}') {
                pos++;
                return array;
            }
            while (true) {
                skipSpaces();
                char c = peek();
                if (c == '{') {
                    array.add(level());
                } else if (c == '"') {
                    array.add(element.apply(quoted()));
                } else {
                    String raw = unquoted();
                    array.add("NULL".equalsIgnoreCase(raw) ? BsonNull.VALUE : element.apply(raw));
                }
                skipSpaces();
                char next = text.charAt(pos++);
                if (next == '}') {
                    return array;
                }
                if (next != ',') {
                    throw new IllegalArgumentException("bad array text at " + (pos - 1));
                }
            }
        }

        private String quoted() {
            pos++; // opening quote
            StringBuilder sb = new StringBuilder();
            while (true) {
                char c = text.charAt(pos++);
                if (c == '\\') {
                    sb.append(text.charAt(pos++));
                } else if (c == '"') {
                    return sb.toString();
                } else {
                    sb.append(c);
                }
            }
        }

        private String unquoted() {
            int start = pos;
            while (pos < text.length() && text.charAt(pos) != ',' && text.charAt(pos) != '}') {
                pos++;
            }
            return text.substring(start, pos).trim();
        }

        private void expect(char c) {
            skipSpaces();
            if (text.charAt(pos) != c) {
                throw new IllegalArgumentException("expected '" + c + "' at " + pos);
            }
            pos++;
        }

        private char peek() {
            return text.charAt(pos);
        }

        private void skipSpaces() {
            while (pos < text.length() && Character.isWhitespace(text.charAt(pos))) {
                pos++;
            }
        }
    }
}
