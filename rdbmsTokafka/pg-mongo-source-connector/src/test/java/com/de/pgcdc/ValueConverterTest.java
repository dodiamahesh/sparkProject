package com.de.pgcdc;

import com.de.pgcdc.ValueConverter.Target;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValueConverterTest {

    static TypeRegistry standardTypes() {
        TypeRegistry types = new TypeRegistry();
        types.add(16, "bool", 'B', 'b', 0, 0);
        types.add(17, "bytea", 'U', 'b', 0, 0);
        types.add(20, "int8", 'N', 'b', 0, 0);
        types.add(21, "int2", 'N', 'b', 0, 0);
        types.add(23, "int4", 'N', 'b', 0, 0);
        types.add(25, "text", 'S', 'b', 0, 0);
        types.add(701, "float8", 'N', 'b', 0, 0);
        types.add(790, "money", 'N', 'b', 0, 0);
        types.add(1043, "varchar", 'S', 'b', 0, 0);
        types.add(1082, "date", 'D', 'b', 0, 0);
        types.add(1083, "time", 'D', 'b', 0, 0);
        types.add(1114, "timestamp", 'D', 'b', 0, 0);
        types.add(1184, "timestamptz", 'D', 'b', 0, 0);
        types.add(1700, "numeric", 'N', 'b', 0, 0);
        types.add(2950, "uuid", 'U', 'b', 0, 0);
        types.add(3802, "jsonb", 'U', 'b', 0, 0);
        types.add(1007, "_int4", 'A', 'b', 0, 23);
        types.add(1009, "_text", 'A', 'b', 0, 25);
        // EPAS-like alias as a domain over varchar, and a user domain over numeric
        types.add(90001, "varchar2", 'S', 'd', 1043, 0);
        types.add(90002, "amount", 'N', 'd', 1700, 0);
        return types;
    }

    private final ValueConverter converter = new ValueConverter(standardTypes(), ZoneId.of("UTC"));

    private BsonValue c(int oid, String text) {
        return converter.convert(oid, text, Target.AUTO);
    }

    private static String json(BsonValue value) {
        return ChangeEventBuilder.toJson(new BsonDocument("v", value));
    }

    @Test
    void numbers() {
        assertEquals("{\"v\": {\"$numberInt\": \"42\"}}", json(c(23, "42")));
        assertEquals("{\"v\": {\"$numberLong\": \"9000000000\"}}", json(c(20, "9000000000")));
        assertEquals("{\"v\": {\"$numberDecimal\": \"150.50\"}}", json(c(1700, "150.50")));
        assertEquals("{\"v\": {\"$numberDouble\": \"1.5\"}}", json(c(701, "1.5")));
        assertEquals(new BsonString("$1,000.00"), c(790, "$1,000.00"));
        // numeric with more than 34 digits does not fit Decimal128: kept as string, row not lost
        String big = "1234567890123456789012345678901234567.5";
        assertEquals(new BsonString(big), c(1700, big));
        assertEquals(Decimal128.parse("99.95"), c(90002, "99.95").asDecimal128().getValue());
    }

    @Test
    void datesUseUtcMillis() {
        assertEquals(Instant.parse("2024-01-15T00:00:00Z").toEpochMilli(), c(1082, "2024-01-15").asDateTime().getValue());
        assertEquals(Instant.parse("2024-01-01T09:30:00.123Z").toEpochMilli(),
                c(1114, "2024-01-01 09:30:00.123456").asDateTime().getValue());
        assertEquals(Instant.parse("2026-11-25T04:45:30Z").toEpochMilli(),
                c(1184, "2026-11-25 10:15:30+05:30").asDateTime().getValue());
        assertEquals(Instant.parse("2026-11-25T10:15:30Z").toEpochMilli(),
                c(1184, "2026-11-25 10:15:30+00").asDateTime().getValue());
        assertEquals(new BsonString("infinity"), c(1184, "infinity"));
        assertEquals(new BsonString("10:15:00"), c(1083, "10:15:00"));
    }

    @Test
    void otherTypes() {
        assertTrue(c(16, "t").asBoolean().getValue());
        assertEquals(BsonNull.VALUE, c(23, null));
        assertEquals(new BsonString("Ahmedabad"), c(90001, "Ahmedabad"));
        assertEquals(new BsonString("9b0c1a3e-1d2f-4a5b-8c7d-6e5f4a3b2c1d"), c(2950, "9b0c1a3e-1d2f-4a5b-8c7d-6e5f4a3b2c1d"));
        assertArrayEquals(new byte[]{'H', 'i'}, c(17, "\\x4869").asBinary().getData());

        BsonDocument extra = c(3802, "{\"floors\": 2, \"parking\": true}").asDocument();
        assertEquals(new BsonInt32(2), extra.get("floors"));

        BsonArray tags = c(1009, "{fast,\"ccs 2\",NULL,\"a\\\"b\"}").asArray();
        assertEquals(new BsonString("fast"), tags.get(0));
        assertEquals(new BsonString("ccs 2"), tags.get(1));
        assertEquals(BsonNull.VALUE, tags.get(2));
        assertEquals(new BsonString("a\"b"), tags.get(3));

        BsonArray matrix = c(1007, "{{1,2},{3,4}}").asArray();
        assertEquals(new BsonInt32(4), matrix.get(1).asArray().get(1));
        assertEquals(0, c(1007, "{}").asArray().size());
    }

    @Test
    void forcedTargetType() {
        assertEquals("{\"v\": {\"$numberDouble\": \"150.5\"}}", json(converter.convert(1700, "150.50", Target.DOUBLE)));
        assertEquals(new BsonString("42"), converter.convert(23, "42", Target.STRING));
        assertEquals("65a1f0c2e4b0a1b2c3d4e5f6",
                converter.convert(25, "65a1f0c2e4b0a1b2c3d4e5f6", Target.OBJECTID).asObjectId().getValue().toHexString());
        assertEquals(new BsonString("not-an-oid"), converter.convert(25, "not-an-oid", Target.OBJECTID));
    }
}
