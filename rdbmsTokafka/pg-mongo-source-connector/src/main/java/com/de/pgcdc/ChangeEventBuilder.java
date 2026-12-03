package com.de.pgcdc;

import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;

/**
 * Builds change events in the MongoDB change stream / MongoDB source connector format.
 * The only differences: ns.coll is the source TABLE name, and the extra field "dbType" (default "RDBMS").
 * <pre>
 * {
 *   "_id":           {"_data": "000000000172A3F8000002E900000001"},     resume token (LSN + xid + position)
 *   "operationType": "insert" | "update" | "delete" | "drop",
 *   "clusterTime":   {"$timestamp": {"t": 1793128500, "i": 1}},
 *   "wallTime":      {"$date": {"$numberLong": "1793128500123"}},       commit time in the source
 *   "fullDocument":  {"_id": ..., "stationName": "...", ...},          insert / update
 *   "ns":            {"db": "proddb", "coll": "station"},
 *   "documentKey":   {"_id": ...},                                      primary key
 *   "updateDescription": {"updatedFields": {...}, "removedFields": [], "truncatedArrays": []},   update
 *   "dbType":        "RDBMS"
 * }
 * </pre>
 * Snapshot rows (existing data) look like the connector's copy_existing events:
 * "_id": {"_id": ..., "copyingData": true}, operationType "insert", no clusterTime / wallTime.
 *
 * JSON is written in canonical Extended JSON ({"$numberInt": "5"}, {"$date": ...}), the same as
 * output.json.formatter = com.mongodb.kafka.connect.source.json.formatter.ExtendedJson.
 */
public class ChangeEventBuilder {

    private static final JsonWriterSettings JSON = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();

    /** Where the change happened in the stream (null fields for snapshot rows). */
    public record Position(long finalLsn, int xid, int sequence, long commitTimeMillis) {
        BsonDocument token() {
            return new BsonDocument("_data", new BsonString(
                    String.format("%016X%08X%08X", finalLsn, xid & 0xFFFFFFFFL, sequence)));
        }
    }

    private final String nsDb;
    private final String dbType;

    public ChangeEventBuilder(String nsDb, String dbType) {
        this.nsDb = nsDb;
        this.dbType = dbType;
    }

    public BsonDocument insert(Position position, String table, BsonValue id, BsonDocument fullDocument) {
        BsonDocument event = header(position, "insert");
        event.put("fullDocument", fullDocument);
        return finish(event, table, id);
    }

    public BsonDocument snapshotInsert(String table, BsonValue id, BsonDocument fullDocument) {
        BsonDocument token = new BsonDocument("_id", id).append("copyingData", BsonBoolean.TRUE);
        BsonDocument event = new BsonDocument("_id", token).append("operationType", new BsonString("insert"));
        event.put("fullDocument", fullDocument);
        return finish(event, table, id);
    }

    /** Update with the full new row (like change.stream.full.document = updateLookup). */
    public BsonDocument update(Position position, String table, BsonValue id, BsonDocument fullDocument,
                               BsonDocument updatedFields) {
        BsonDocument event = header(position, "update");
        if (fullDocument != null) {
            event.put("fullDocument", fullDocument);
        }
        finish(event, table, id);
        event.remove("dbType");
        event.put("updateDescription", new BsonDocument("updatedFields", updatedFields)
                .append("removedFields", new BsonArray())
                .append("truncatedArrays", new BsonArray()));
        event.put("dbType", new BsonString(dbType));
        return event;
    }

    public BsonDocument delete(Position position, String table, BsonValue id) {
        return finish(header(position, "delete"), table, id);
    }

    /** TRUNCATE of a table -> "drop" event (the subscriber drops the target only with apply.drop=true). */
    public BsonDocument drop(Position position, String table) {
        BsonDocument event = header(position, "drop");
        event.put("ns", ns(table));
        event.put("dbType", new BsonString(dbType));
        return event;
    }

    public static String toJson(BsonDocument document) {
        return document.toJson(JSON);
    }

    private BsonDocument header(Position position, String operation) {
        BsonDocument event = new BsonDocument("_id", position.token());
        event.put("operationType", new BsonString(operation));
        event.put("clusterTime", new BsonTimestamp((int) (position.commitTimeMillis() / 1000L), position.sequence()));
        event.put("wallTime", new BsonDateTime(position.commitTimeMillis()));
        return event;
    }

    private BsonDocument finish(BsonDocument event, String table, BsonValue id) {
        event.put("ns", ns(table));
        event.put("documentKey", new BsonDocument("_id", id));
        event.put("dbType", new BsonString(dbType));
        return event;
    }

    private BsonDocument ns(String table) {
        return new BsonDocument("db", new BsonString(nsDb)).append("coll", new BsonString(table));
    }
}
