package com.de.pgcdc;

import com.de.pgcdc.PgOutputDecoder.Value;
import org.postgresql.replication.LogSequenceNumber;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/** SQL against the source database: table structure, publication, replication slot, snapshot chunks. */
public final class SourceCatalog {

    private SourceCatalog() {
    }

    /** @param formatType for example "integer", "character varying(100)", "numeric(12,2)" (used in casts) */
    public record ColumnInfo(String name, int typeOid, String formatType) { }

    /** @param replicaIdentity d = default (primary key), f = full, i = index, n = nothing */
    public record TableInfo(String schema, String table, long oid, char replicaIdentity,
                            List<ColumnInfo> columns, List<String> pkColumns) {

        public List<String> columnNames() {
            return columns.stream().map(ColumnInfo::name).toList();
        }

        public int[] typeOids() {
            return columns.stream().mapToInt(ColumnInfo::typeOid).toArray();
        }

        public ColumnInfo column(String name) {
            return columns.stream().filter(c -> c.name().equals(name)).findFirst().orElseThrow();
        }
    }

    public record SlotInfo(String plugin, long confirmedFlushLsn, boolean active) { }

    /** @return null when the table does not exist */
    public static TableInfo loadTable(Connection connection, String schema, String table) throws SQLException {
        long oid;
        char replicaIdentity;
        String tableSql = "SELECT c.oid::int8, c.relreplident FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                + "WHERE n.nspname = ? AND c.relname = ? AND c.relkind IN ('r', 'p')";
        try (PreparedStatement statement = connection.prepareStatement(tableSql)) {
            statement.setString(1, schema);
            statement.setString(2, table);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                oid = rs.getLong(1);
                String identity = rs.getString(2);
                replicaIdentity = identity == null || identity.isEmpty() ? 'd' : identity.charAt(0);
            }
        }

        List<ColumnInfo> columns = new ArrayList<>();
        String columnSql = "SELECT a.attname, a.atttypid::int8, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
                + "WHERE a.attrelid = ?::oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum";
        try (PreparedStatement statement = connection.prepareStatement(columnSql)) {
            statement.setLong(1, oid);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    columns.add(new ColumnInfo(rs.getString(1), (int) rs.getLong(2), rs.getString(3)));
                }
            }
        }

        List<String> pk = new ArrayList<>();
        String pkSql = "SELECT a.attname FROM pg_index i "
                + "CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) "
                + "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
                + "WHERE i.indrelid = ?::oid AND i.indisprimary ORDER BY k.ord";
        try (PreparedStatement statement = connection.prepareStatement(pkSql)) {
            statement.setLong(1, oid);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    pk.add(rs.getString(1));
                }
            }
        }
        return new TableInfo(schema, table, oid, replicaIdentity, columns, pk);
    }

    public static boolean publicationExists(Connection connection, String publication) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT 1 FROM pg_publication WHERE pubname = ?")) {
            statement.setString(1, publication);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    /** An empty publication (publishes insert, update, delete, truncate); tables are added one by one. */
    public static void createPublication(Connection connection, String publication) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE PUBLICATION " + quote(publication));
        }
    }

    public static boolean inPublication(Connection connection, String publication, String schema, String table)
            throws SQLException {
        String sql = "SELECT 1 FROM pg_publication_tables WHERE pubname = ? AND schemaname = ? AND tablename = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, publication);
            statement.setString(2, schema);
            statement.setString(3, table);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    public static void addToPublication(Connection connection, String publication, String schema, String table)
            throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("ALTER PUBLICATION " + quote(publication) + " ADD TABLE " + quote(schema) + "." + quote(table));
        }
    }

    /** @return null when the slot does not exist */
    public static SlotInfo slot(Connection connection, String slot) throws SQLException {
        String sql = "SELECT plugin, confirmed_flush_lsn::text, active FROM pg_replication_slots "
                + "WHERE slot_name = ? AND slot_type = 'logical'";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, slot);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                String lsn = rs.getString(2);
                return new SlotInfo(rs.getString(1), lsn == null ? 0 : LogSequenceNumber.valueOf(lsn).asLong(),
                        rs.getBoolean(3));
            }
        }
    }

    /** @return the LSN from which the new slot has changes */
    public static long createSlot(Connection connection, String slot) throws SQLException {
        String sql = "SELECT lsn::text FROM pg_create_logical_replication_slot(?, 'pgoutput')";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, slot);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return LogSequenceNumber.valueOf(rs.getString(1)).asLong();
            }
        }
    }

    public static String currentDatabase(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT current_database()")) {
            rs.next();
            return rs.getString(1);
        }
    }

    /**
     * Reads the next chunk of a table in primary key order (keyset paging): rows with pk > lastPk.
     * Every column is read as text (col::text), the same text form pgoutput sends, so one converter serves both.
     *
     * @param lastPk text values of the last primary key read, null = from the start
     */
    public static List<List<Value>> readChunk(Connection connection, TableInfo table, List<String> lastPk, int limit)
            throws SQLException {
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < table.columns().size(); i++) {
            sql.append(i == 0 ? "" : ", ").append(quote(table.columns().get(i).name())).append("::text");
        }
        sql.append(" FROM ").append(quote(table.schema())).append('.').append(quote(table.table()));
        String pkList = String.join(", ", table.pkColumns().stream().map(SourceCatalog::quote).toList());
        if (lastPk != null) {
            sql.append(" WHERE (").append(pkList).append(") > (");
            for (int i = 0; i < table.pkColumns().size(); i++) {
                String type = table.column(table.pkColumns().get(i)).formatType();
                sql.append(i == 0 ? "" : ", ").append("CAST(? AS ").append(type).append(')');
            }
            sql.append(')');
        }
        sql.append(" ORDER BY ").append(pkList).append(" LIMIT ").append(limit);

        List<List<Value>> rows = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            if (lastPk != null) {
                for (int i = 0; i < lastPk.size(); i++) {
                    statement.setString(i + 1, lastPk.get(i));
                }
            }
            try (ResultSet rs = statement.executeQuery()) {
                int count = table.columns().size();
                while (rs.next()) {
                    List<Value> row = new ArrayList<>(count);
                    for (int i = 1; i <= count; i++) {
                        String text = rs.getString(i);
                        row.add(text == null ? Value.NULL : new Value('t', text));
                    }
                    rows.add(row);
                }
            }
        }
        return rows;
    }

    /** "my table" -> "\"my table\"" (identifier quoting). */
    public static String quote(String identifier) {
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }
}
