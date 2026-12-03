package com.de.pgcdc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;

/**
 * All types of the source database (pg_type), so a column type OID can be turned into a value kind.
 *
 * Type OIDs are NOT hard coded: EDB EPAS has its own types (VARCHAR2, NUMBER, CLOB, BLOB, Redwood DATE ...)
 * and user domains. A domain is resolved to its base type; an unknown type falls back to its category.
 */
public class TypeRegistry {

    /** How a value of a type is converted (see ValueConverter). */
    public enum Kind { INT32, INT64, DOUBLE, DECIMAL, BOOL, STRING, DATE, TIMESTAMP, TIMESTAMPTZ, JSON, BYTES, ARRAY }

    /** @param elementOid for ARRAY: the OID of the element type */
    public record TypeInfo(int oid, String name, Kind kind, int elementOid) { }

    private record Row(int oid, String name, char category, char typtype, int baseOid, int elementOid) { }

    private final Map<Integer, Row> rows = new HashMap<>();
    private final Map<Integer, TypeInfo> resolved = new HashMap<>();

    public static TypeRegistry load(Connection connection) throws SQLException {
        TypeRegistry registry = new TypeRegistry();
        registry.reload(connection);
        return registry;
    }

    public synchronized void reload(Connection connection) throws SQLException {
        String sql = "SELECT oid::int8, typname, typcategory, typtype, typbasetype::int8, typelem::int8 FROM pg_type";
        Map<Integer, Row> loaded = new HashMap<>();
        try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                int oid = (int) rs.getLong(1);
                loaded.put(oid, new Row(oid, rs.getString(2), first(rs.getString(3)), first(rs.getString(4)),
                        (int) rs.getLong(5), (int) rs.getLong(6)));
            }
        }
        rows.clear();
        rows.putAll(loaded);
        resolved.clear();
    }

    public synchronized boolean knows(int oid) {
        return rows.containsKey(oid);
    }

    /** Adds one type by hand (unit tests, no database). */
    public synchronized void add(int oid, String name, char category, char typtype, int baseOid, int elementOid) {
        rows.put(oid, new Row(oid, name, category, typtype, baseOid, elementOid));
        resolved.clear();
    }

    public synchronized TypeInfo resolve(int oid) {
        TypeInfo info = resolved.get(oid);
        if (info == null) {
            info = compute(oid, 0);
            resolved.put(oid, info);
        }
        return info;
    }

    private TypeInfo compute(int oid, int depth) {
        Row row = rows.get(oid);
        if (row == null) {
            return new TypeInfo(oid, "oid:" + oid, Kind.STRING, 0);
        }
        // domain (for example an EPAS alias or CREATE DOMAIN) -> its base type
        if (row.typtype() == 'd' && row.baseOid() != 0 && depth < 10) {
            TypeInfo base = compute(row.baseOid(), depth + 1);
            return new TypeInfo(oid, row.name(), base.kind(), base.elementOid());
        }
        if (row.category() == 'A' && row.elementOid() != 0) {
            return new TypeInfo(oid, row.name(), Kind.ARRAY, row.elementOid());
        }
        return new TypeInfo(oid, row.name(), kindOf(row), 0);
    }

    private static Kind kindOf(Row row) {
        switch (row.name()) {
            case "int2":
            case "int4":
                return Kind.INT32;
            case "int8":
            case "oid":
                return Kind.INT64;
            case "float4":
            case "float8":
                return Kind.DOUBLE;
            case "numeric":
            case "number":          // EPAS
                return Kind.DECIMAL;
            case "bool":
                return Kind.BOOL;
            case "date":
                return Kind.DATE;
            case "timestamp":
                return Kind.TIMESTAMP;
            case "timestamptz":
                return Kind.TIMESTAMPTZ;
            case "json":
            case "jsonb":
                return Kind.JSON;
            case "bytea":
            case "blob":            // EPAS
                return Kind.BYTES;
            case "money":           // "$1,000.00" is not a number
                return Kind.STRING;
            default:
                break;
        }
        // unknown base type: use the category. N = numeric, B = boolean. Everything else (time, interval,
        // uuid, inet, varchar2, clob, enums ...) stays text: no information is lost.
        return switch (row.category()) {
            case 'N' -> Kind.DECIMAL;
            case 'B' -> Kind.BOOL;
            default -> Kind.STRING;
        };
    }

    private static char first(String text) {
        return text == null || text.isEmpty() ? ' ' : text.charAt(0);
    }
}
