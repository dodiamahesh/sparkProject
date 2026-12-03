package com.de.pgcdc;

import com.de.pgcdc.ValueConverter.Target;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Reads the mapping tables from the meta database:
 * <pre>
 *   meta.rdbms_table_mapping   which source tables are captured (+ their MongoDB destination collection,
 *                              snapshot settings, snapshot status written back by the connector)
 *   meta.rdbms_column_mapping  optional: source column -> mongo key (dot = nested), forced type, include
 * </pre>
 * Script: sql/meta/01_rdbms_mapping_tables.sql
 */
public class MappingRepository {

    private static final Logger log = LoggerFactory.getLogger(MappingRepository.class);

    public record ColumnMapping(String sourceColumn, String mongoKey, Target targetType, boolean include) { }

    /**
     * @param snapshotMode       INITIAL = copy the existing rows once, NEVER = only new changes
     * @param snapshotVersion    raise it by 1 to copy the table again
     * @param unmappedPolicy     AUTO = a column without a column-mapping row gets the default key rule, IGNORE = left out
     */
    public record TableMapping(long id, String schema, String table, String collection, String snapshotMode,
                               int snapshotVersion, String unmappedPolicy, Map<String, ColumnMapping> columns) {
        public String key() {
            return schema + "." + table;
        }
    }

    private final String url;
    private final String user;
    private final String password;
    private final String tableTable;
    private final String columnTable;

    public MappingRepository(String url, String user, String password, String tableTable, String columnTable) {
        this.url = url;
        this.user = user;
        this.password = password;
        this.tableTable = tableTable;
        this.columnTable = columnTable;
    }

    private Connection connect() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    /** All active table mappings with their column mappings. */
    public List<TableMapping> loadActive() {
        String tableSql = "SELECT id, source_schema, source_table, mongo_collection, snapshot_mode, snapshot_version, "
                + "unmapped_column_policy FROM " + tableTable + " WHERE active ORDER BY id";
        String columnSql = "SELECT c.table_mapping_id, c.source_column, c.mongo_key, c.target_type, c.include FROM "
                + columnTable + " c JOIN " + tableTable + " t ON t.id = c.table_mapping_id WHERE t.active";
        try (Connection connection = connect()) {
            Map<Long, Map<String, ColumnMapping>> columnsById = new HashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(columnSql);
                 ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    String column = rs.getString(2);
                    String type = rs.getString(4);
                    Target target = type == null || type.isBlank() ? Target.AUTO
                            : Target.valueOf(type.trim().toUpperCase(Locale.ROOT));
                    columnsById.computeIfAbsent(rs.getLong(1), k -> new LinkedHashMap<>())
                            .put(column, new ColumnMapping(column, blankToNull(rs.getString(3)), target, rs.getBoolean(5)));
                }
            }
            List<TableMapping> mappings = new ArrayList<>();
            Map<String, String> seenTableNames = new HashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(tableSql);
                 ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    long id = rs.getLong(1);
                    TableMapping mapping = new TableMapping(id, rs.getString(2), rs.getString(3), rs.getString(4),
                            rs.getString(5).trim().toUpperCase(Locale.ROOT), rs.getInt(6),
                            rs.getString(7).trim().toUpperCase(Locale.ROOT),
                            columnsById.getOrDefault(id, Map.of()));
                    // ns.coll = table name only, so the same table name in two schemas cannot be told apart
                    String other = seenTableNames.putIfAbsent(mapping.table(), mapping.key());
                    if (other != null) {
                        log.error("Table name '{}' is mapped twice ({} and {}): ns.coll would be the same. "
                                + "{} is ignored", mapping.table(), other, mapping.key(), mapping.key());
                        continue;
                    }
                    mappings.add(mapping);
                }
            }
            return mappings;
        } catch (SQLException | IllegalArgumentException e) {
            throw new IllegalStateException("Cannot read mapping tables " + tableTable + " / " + columnTable
                    + " (" + url + "): " + e.getMessage(), e);
        }
    }

    /**
     * Writes the snapshot status back (for people looking at the table). Best effort: an error is only logged,
     * the real progress is in the Kafka Connect offsets.
     */
    public void updateStatus(long id, String status, Long rows, String message) {
        String sql = "UPDATE " + tableTable + " SET snapshot_status = ?, "
                + "snapshot_rows = COALESCE(?, snapshot_rows), status_message = ?, "
                + "snapshot_started_at = CASE WHEN ? = 'RUNNING' THEN now() ELSE snapshot_started_at END, "
                + "snapshot_finished_at = CASE WHEN ? IN ('DONE', 'SKIPPED') THEN now() "
                + "WHEN ? IN ('PENDING', 'RUNNING') THEN NULL ELSE snapshot_finished_at END "
                + "WHERE id = ?";
        try (Connection connection = connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, status);
            if (rows == null) {
                statement.setNull(2, java.sql.Types.BIGINT);
            } else {
                statement.setLong(2, rows);
            }
            statement.setString(3, message);
            statement.setString(4, status);
            statement.setString(5, status);
            statement.setString(6, status);
            statement.setLong(7, id);
            statement.executeUpdate();
        } catch (SQLException e) {
            log.warn("Could not write snapshot status {} of mapping id {}: {}", status, id, e.getMessage());
        }
    }

    private static String blankToNull(String text) {
        return text == null || text.isBlank() ? null : text.trim();
    }
}
