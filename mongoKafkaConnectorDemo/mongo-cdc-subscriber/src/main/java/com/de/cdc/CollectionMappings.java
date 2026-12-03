package com.de.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Reads the source -> destination mapping from the PostgreSQL meta table (default meta.cdc_collection_mapping):
 * <pre>
 *   source       destination     db_type   active
 *   products     raw_products    NOSQL     true      -> MongoDB collection "products" is written to bronze_db.raw_products
 *   customers    customers       NOSQL     true
 *   station      sql_station     SQL       true      -> SQL table "station" is written to bronze_db.sql_station
 *   orders       orders          NOSQL     false     -> not active: events of "orders" are rejected (DLQ)
 * </pre>
 * db_type = the type of the SOURCE: NOSQL = a MongoDB collection, SQL = a SQL table. The destination is always
 * a collection in the target (bronze) database. One subscriber reads one source system (one topic), so it uses only
 * the rows of its own type (setting source.db.type). The same name can exist as a collection AND as a table.
 *
 * Only rows with active = true are loaded. The table is read again for every Kafka batch, so a change in the
 * table (new row, active on/off, other destination) is used from the next batch on, without a restart.
 */
public class CollectionMappings {

    private final MetaDatabase metaDb;
    private final String table;

    public CollectionMappings(Properties config, MetaDatabase metaDb) {
        this.metaDb = metaDb;
        this.table = MetaDatabase.tableName(config, "mapping.table", "meta.cdc_collection_mapping");
    }

    public String table() {
        return table;
    }

    /** Default source type of this subscriber's topic (messages without "dbType"): NOSQL or SQL. */
    public String sourceDbType() {
        return metaDb.sourceDbType();
    }

    /** Source type of one message: its "dbType" field, or source.db.type when it has none. */
    public String messageDbType(String dbTypeField) {
        return metaDb.messageDbType(dbTypeField);
    }

    /**
     * Loads the active mappings of ALL source types. One topic can carry MongoDB events (no "dbType" -> source.db.type)
     * and RDBMS events ("dbType": "RDBMS" -> SQL), so each message is looked up with its own type.
     *
     * @return db type -> (source collection/table -> destination collection), e.g. "SQL" -> {"station" -> "sql_station"}
     * @throws IllegalStateException when the table cannot be read (PostgreSQL down, table missing).
     *         The batch is then not applied and not committed, so no message is lost.
     */
    public Map<String, Map<String, String>> loadActiveByType() {
        String sql = "SELECT UPPER(db_type), source, destination FROM " + table + " WHERE active";
        Map<String, Map<String, String>> mappings = new LinkedHashMap<>();
        try (Connection connection = metaDb.connect();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                mappings.computeIfAbsent(rows.getString(1), t -> new LinkedHashMap<>())
                        .put(rows.getString(2), rows.getString(3));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read the collection mapping table " + table
                    + " (" + metaDb.jdbcUrl() + "): " + e.getMessage(), e);
        }
        return mappings;
    }
}
