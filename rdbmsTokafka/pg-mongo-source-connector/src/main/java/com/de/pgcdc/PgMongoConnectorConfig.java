package com.de.pgcdc;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigException;

import java.util.Map;

/** All settings of the connector (the JSON config posted to Kafka Connect). */
public class PgMongoConnectorConfig extends AbstractConfig {

    // ---- source database (PostgreSQL / EDB EPAS) ----
    public static final String SOURCE_JDBC_URL = "source.jdbc.url";
    public static final String SOURCE_JDBC_USER = "source.jdbc.user";
    public static final String SOURCE_JDBC_PASSWORD = "source.jdbc.password";

    // ---- meta database (mapping tables) ----
    public static final String MAPPING_JDBC_URL = "mapping.jdbc.url";
    public static final String MAPPING_JDBC_USER = "mapping.jdbc.user";
    public static final String MAPPING_JDBC_PASSWORD = "mapping.jdbc.password";
    public static final String MAPPING_TABLE_TABLE = "mapping.table.table";
    public static final String MAPPING_COLUMN_TABLE = "mapping.column.table";
    public static final String MAPPING_REFRESH_MS = "mapping.refresh.interval.ms";

    // ---- output ----
    public static final String TOPIC = "topic";
    public static final String NS_DB = "ns.db";
    public static final String DB_TYPE = "db.type";
    public static final String KEY_FORMAT = "key.format";
    public static final String KEY_NAMING = "key.naming";
    public static final String PK_KEEP_AS_FIELD = "pk.keep.as.field";
    public static final String TIMESTAMP_ZONE = "timestamp.zone";
    public static final String TRUNCATE_EVENT = "truncate.event";

    // ---- replication ----
    public static final String SLOT_NAME = "slot.name";
    public static final String PUBLICATION_NAME = "publication.name";
    public static final String PUBLICATION_MANAGE = "publication.manage";
    public static final String SLOT_MISSING_POLICY = "slot.missing.policy";
    public static final String STATUS_INTERVAL_MS = "status.interval.ms";

    // ---- snapshot / polling ----
    public static final String SNAPSHOT_CHUNK_SIZE = "snapshot.chunk.size";
    public static final String POLL_MAX_RECORDS = "poll.max.records";
    public static final String POLL_IDLE_MS = "poll.idle.ms";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(SOURCE_JDBC_URL, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH,
                    "Source DB, e.g. jdbc:postgresql://epas-host:5444/proddb")
            .define(SOURCE_JDBC_USER, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH,
                    "Source user: needs REPLICATION + SELECT on the mapped tables")
            .define(SOURCE_JDBC_PASSWORD, Type.PASSWORD, "", Importance.HIGH, "Source password")

            .define(MAPPING_JDBC_URL, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH,
                    "Meta DB that holds the mapping tables, e.g. jdbc:postgresql://localhost:5433/silver")
            .define(MAPPING_JDBC_USER, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH, "Meta DB user")
            .define(MAPPING_JDBC_PASSWORD, Type.PASSWORD, "", Importance.HIGH, "Meta DB password")
            .define(MAPPING_TABLE_TABLE, Type.STRING, "meta.rdbms_table_mapping", Importance.MEDIUM,
                    "Table mapping: which source tables are captured")
            .define(MAPPING_COLUMN_TABLE, Type.STRING, "meta.rdbms_column_mapping", Importance.MEDIUM,
                    "Column mapping: source column -> mongo key / type")
            .define(MAPPING_REFRESH_MS, Type.LONG, 30_000L, ConfigDef.Range.atLeast(1_000), Importance.MEDIUM,
                    "How often the mapping tables are read again (new tables are picked up without restart)")

            .define(TOPIC, Type.STRING, "sourceMongo_db", Importance.HIGH,
                    "The ONE topic for all tables (the same topic the MongoDB source connector writes to)")
            .define(NS_DB, Type.STRING, "", Importance.MEDIUM,
                    "Value of ns.db in every event. Empty = name of the source database")
            .define(DB_TYPE, Type.STRING, "RDBMS", Importance.MEDIUM,
                    "Value of the top-level field \"dbType\" in every event (the subscriber reads it)")
            .define(KEY_FORMAT, Type.STRING, "DOCUMENT_KEY", ConfigDef.ValidString.in("DOCUMENT_KEY", "RESUME_TOKEN"),
                    Importance.MEDIUM, "Kafka message key: DOCUMENT_KEY = {\"_id\": pk} (same row -> same partition, "
                            + "order kept), RESUME_TOKEN = {\"_id\": {\"_data\": ...}} like the MongoDB connector")
            .define(KEY_NAMING, Type.STRING, "CAMEL_CASE", ConfigDef.ValidString.in("CAMEL_CASE", "AS_IS", "LOWER_CASE"),
                    Importance.MEDIUM, "Default rule for a column without mongo_key: station_name -> stationName")
            .define(PK_KEEP_AS_FIELD, Type.BOOLEAN, true, Importance.LOW,
                    "true = the primary key column is also kept as a normal field next to _id")
            .define(TIMESTAMP_ZONE, Type.STRING, "UTC", Importance.MEDIUM,
                    "Time zone of 'timestamp without time zone' and 'date' values")
            .define(TRUNCATE_EVENT, Type.STRING, "drop", ConfigDef.ValidString.in("drop", "skip"), Importance.LOW,
                    "TRUNCATE -> a MongoDB 'drop' event (the subscriber applies it only with apply.drop=true), or skip")

            .define(SLOT_NAME, Type.STRING, "mongo_fmt_slot", Importance.HIGH, "Logical replication slot (pgoutput)")
            .define(PUBLICATION_NAME, Type.STRING, "mongo_fmt_pub", Importance.HIGH, "Publication with the captured tables")
            .define(PUBLICATION_MANAGE, Type.BOOLEAN, true, Importance.MEDIUM,
                    "true = connector creates the publication and adds mapped tables to it (needs table ownership). "
                            + "false = DBA does it; a mapped table that is not in the publication is skipped with an error")
            .define(SLOT_MISSING_POLICY, Type.STRING, "FAIL", ConfigDef.ValidString.in("FAIL", "RECREATE_AND_RESNAPSHOT"),
                    Importance.HIGH, "Offsets exist but the slot is gone (failover, dropped): FAIL = stop "
                            + "(no silent data gap), RECREATE_AND_RESNAPSHOT = new slot + snapshot of all tables again")
            .define(STATUS_INTERVAL_MS, Type.INT, 10_000, Importance.LOW, "Status (flushed LSN) sent to the server every ...ms")

            .define(SNAPSHOT_CHUNK_SIZE, Type.INT, 5_000, ConfigDef.Range.between(1, 1_000_000), Importance.MEDIUM,
                    "Rows per snapshot chunk (one chunk per poll, between the live changes)")
            .define(POLL_MAX_RECORDS, Type.INT, 2_000, ConfigDef.Range.atLeast(1), Importance.LOW,
                    "At most this many live change records per poll")
            .define(POLL_IDLE_MS, Type.LONG, 200L, Importance.LOW, "Wait when there is nothing to send");

    public PgMongoConnectorConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);
        if (getString(TOPIC).isBlank()) {
            throw new ConfigException(TOPIC, "", "must not be empty");
        }
        tableName(MAPPING_TABLE_TABLE);
        tableName(MAPPING_COLUMN_TABLE);
    }

    public String password(String key) {
        return getPassword(key) == null ? "" : getPassword(key).value();
    }

    /** A table name that goes into SQL text: only "schema.table" characters are allowed. */
    public String tableName(String key) {
        String table = getString(key).trim();
        if (!table.matches("[A-Za-z0-9_]+(\\.[A-Za-z0-9_]+)?")) {
            throw new ConfigException(key, table, "not a valid table name");
        }
        return table;
    }
}
