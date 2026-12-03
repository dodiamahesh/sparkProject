package com.de.pgcdc;

import com.de.pgcdc.ChangeEventBuilder.Position;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The events must be readable exactly like the MongoDB source connector's events by the subscriber
 * (mongo-cdc-subscriber ChangeEventApplier): same field names, Extended JSON types.
 */
class ChangeEventBuilderTest {

    private final ChangeEventBuilder builder = new ChangeEventBuilder("proddb", "RDBMS");
    private final Position position = new Position(0x16B3748L, 735, 1, 1_793_128_500_123L);

    @Test
    void insertLooksLikeMongoConnectorEvent() {
        BsonDocument full = new BsonDocument("_id", new BsonInt32(7)).append("name", new BsonString("Vadodara"));
        String json = ChangeEventBuilder.toJson(builder.insert(position, "station", new BsonInt32(7), full));

        // what the subscriber does: BsonDocument.parse + these getters
        BsonDocument event = BsonDocument.parse(json);
        assertEquals(List.of("_id", "operationType", "clusterTime", "wallTime", "fullDocument", "ns", "documentKey", "dbType"),
                List.copyOf(event.keySet()));
        assertEquals("insert", event.getString("operationType").getValue());
        assertEquals("station", event.getDocument("ns").getString("coll").getValue());
        assertEquals("proddb", event.getDocument("ns").getString("db").getValue());
        assertEquals(new BsonInt32(7), event.getDocument("documentKey").get("_id"));
        assertEquals(1_793_128_500_123L, event.getDateTime("wallTime").getValue());
        assertEquals(1_793_128_500, event.getTimestamp("clusterTime").getTime());
        assertEquals("RDBMS", event.getString("dbType").getValue());
        assertEquals("00000000016B3748000002DF00000001", event.getDocument("_id").getString("_data").getValue());
        assertTrue(json.contains("\"wallTime\": {\"$date\": {\"$numberLong\": \"1793128500123\"}}"), json);
        assertTrue(json.contains("\"_id\": {\"$numberInt\": \"7\"}"), json);
    }

    @Test
    void snapshotRowIsCopyingData() {
        BsonDocument event = builder.snapshotInsert("station", new BsonInt32(7), new BsonDocument("_id", new BsonInt32(7)));
        assertTrue(event.getDocument("_id").getBoolean("copyingData").getValue());
        assertFalse(event.containsKey("wallTime"));   // subscriber then uses the ingest time
        assertEquals("insert", event.getString("operationType").getValue());
    }

    @Test
    void updateDeleteDrop() {
        BsonDocument update = builder.update(position, "station", new BsonInt32(7), null,
                new BsonDocument("name", new BsonString("new")));
        assertFalse(update.containsKey("fullDocument"));
        assertEquals("new", update.getDocument("updateDescription").getDocument("updatedFields").getString("name").getValue());
        assertEquals(0, update.getDocument("updateDescription").getArray("removedFields").size());
        assertEquals("dbType", List.copyOf(update.keySet()).get(update.size() - 1));

        BsonDocument delete = builder.delete(position, "station", new BsonInt32(7));
        assertEquals("delete", delete.getString("operationType").getValue());
        assertFalse(delete.containsKey("fullDocument"));

        BsonDocument drop = builder.drop(position, "station");
        assertEquals("drop", drop.getString("operationType").getValue());
        assertEquals("station", drop.getDocument("ns").getString("coll").getValue());
    }
}
