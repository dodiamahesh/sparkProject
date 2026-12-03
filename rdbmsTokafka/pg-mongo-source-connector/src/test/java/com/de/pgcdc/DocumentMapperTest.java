package com.de.pgcdc;

import com.de.pgcdc.DocumentMapper.MappedRow;
import com.de.pgcdc.DocumentMapper.Naming;
import com.de.pgcdc.MappingRepository.ColumnMapping;
import com.de.pgcdc.MappingRepository.TableMapping;
import com.de.pgcdc.PgOutputDecoder.Value;
import com.de.pgcdc.ValueConverter.Target;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.jupiter.api.Test;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DocumentMapperTest {

    private final ValueConverter converter = new ValueConverter(ValueConverterTest.standardTypes(), ZoneId.of("UTC"));

    private static Value t(String text) {
        return new Value('t', text);
    }

    @Test
    void defaultKeyRules() {
        assertEquals("stationName", DocumentMapper.defaultKey("station_name", Naming.CAMEL_CASE));
        assertEquals("stationId", DocumentMapper.defaultKey("STATION_ID", Naming.CAMEL_CASE));
        assertEquals("id", DocumentMapper.defaultKey("ID", Naming.CAMEL_CASE));
        assertEquals("createdAt", DocumentMapper.defaultKey("createdAt", Naming.CAMEL_CASE));
        assertEquals("station_name", DocumentMapper.defaultKey("station_name", Naming.AS_IS));
        assertEquals("a_b", DocumentMapper.defaultKey("a.b", Naming.AS_IS));          // no dot in a key
        assertEquals("_price", DocumentMapper.defaultKey("$price", Naming.AS_IS));    // no $ at the start
        assertEquals("_id_col", DocumentMapper.defaultKey("_id", Naming.AS_IS));      // _id is reserved
    }

    @Test
    void explicitMappingNestedAndIgnored() {
        TableMapping mapping = new TableMapping(1, "public", "station", "sql_station", "INITIAL", 1, "AUTO", Map.of(
                "station_name", new ColumnMapping("station_name", "name", Target.AUTO, true),
                "city", new ColumnMapping("city", "address.city", Target.AUTO, true),
                "pincode", new ColumnMapping("pincode", "address.pincode", Target.INT, true),
                "secret", new ColumnMapping("secret", null, Target.AUTO, false),
                "bad", new ColumnMapping("bad", "$bad", Target.AUTO, true)));
        DocumentMapper mapper = new DocumentMapper(mapping, List.of("station_id"), Naming.CAMEL_CASE, true, converter);

        MappedRow row = mapper.map(List.of("station_id", "station_name", "city", "pincode", "secret", "bad", "is_active"),
                new int[]{23, 1043, 1043, 1043, 25, 25, 16},
                List.of(t("1"), t("Ahmedabad Central"), t("Ahmedabad"), t("380001"), t("x"), t("y"), t("t")));
        BsonDocument doc = DocumentMapper.fullDocument(row);

        assertEquals(new BsonInt32(1), doc.get("_id"));
        assertEquals("_id", doc.getFirstKey());
        assertEquals(new BsonInt32(1), doc.get("stationId"));                  // pk.keep.as.field
        assertEquals(new BsonString("Ahmedabad Central"), doc.get("name"));
        assertEquals(new BsonString("Ahmedabad"), doc.getDocument("address").get("city"));
        assertEquals(new BsonInt32(380001), doc.getDocument("address").get("pincode"));
        assertFalse(doc.containsKey("secret"));
        assertEquals(new BsonString("y"), doc.get("bad"));                     // bad mongo_key -> default rule
        assertTrue(doc.getBoolean("isActive").getValue());                     // unmapped -> default rule
    }

    @Test
    void compositeKeyAndIgnorePolicy() {
        TableMapping mapping = new TableMapping(2, "public", "station_owner", "x", "INITIAL", 1, "IGNORE", Map.of(
                "owner_name", new ColumnMapping("owner_name", null, Target.AUTO, true)));
        DocumentMapper mapper = new DocumentMapper(mapping, List.of("station_id", "owner_code"), Naming.CAMEL_CASE,
                false, converter);
        MappedRow row = mapper.map(List.of("station_id", "owner_code", "owner_name", "notes"),
                new int[]{23, 1043, 1043, 25},
                List.of(t("1"), t("OWN-01"), t("Mahesh"), Value.UNCHANGED));

        assertEquals(BsonDocument.parse("{\"stationId\": 1, \"ownerCode\": \"OWN-01\"}"), row.id());
        assertEquals(List.of("ownerName"), List.copyOf(row.fields().keySet()));  // IGNORE + pk.keep.as.field=false
        assertTrue(row.unchanged());
        assertEquals(List.of("1", "OWN-01"), mapper.pkTexts(List.of("station_id", "owner_code", "owner_name", "notes"),
                List.of(t("1"), t("OWN-01"), t("Mahesh"), Value.NULL)));
    }
}
