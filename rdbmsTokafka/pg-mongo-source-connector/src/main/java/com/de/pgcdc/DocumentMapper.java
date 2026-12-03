package com.de.pgcdc;

import com.de.pgcdc.MappingRepository.ColumnMapping;
import com.de.pgcdc.MappingRepository.TableMapping;
import com.de.pgcdc.PgOutputDecoder.Value;
import com.de.pgcdc.ValueConverter.Target;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Turns one row of one table into MongoDB shape: the _id (primary key) and the fields with their mongo keys.
 *
 * Key of a column:
 * <pre>
 *   1. rdbms_column_mapping.mongo_key, if set ("address.city" = nested document { address: { city: ... } })
 *   2. else the default rule (key.naming): CAMEL_CASE station_name -> stationName, LOWER_CASE, AS_IS
 *   MongoDB rules are always applied: no "$" at the start, no "." (except for nesting), no \0, "_id" is reserved.
 * </pre>
 * _id = the primary key value; for a composite key a document { keyA: .., keyB: .. }.
 */
public class DocumentMapper {

    private static final Logger log = LoggerFactory.getLogger(DocumentMapper.class);

    public enum Naming { CAMEL_CASE, AS_IS, LOWER_CASE }

    /** @param path mongo key split at dots; include = false: column is left out of the document */
    record ColumnSpec(String column, List<String> path, Target target, boolean include) {
        String dotted() {
            return String.join(".", path);
        }
    }

    /**
     * One mapped row.
     *
     * @param id        _id, null when a key column has no value (should not happen)
     * @param fields    dotted mongo key -> value, in column order (only columns that were sent)
     * @param unchanged true when at least one column was not sent (unchanged TOAST value of an update)
     */
    public record MappedRow(BsonValue id, LinkedHashMap<String, BsonValue> fields, boolean unchanged) { }

    private final TableMapping mapping;
    private final List<String> pkColumns;
    private final Naming naming;
    private final boolean pkKeepAsField;
    private final ValueConverter converter;
    private final Map<String, ColumnSpec> specs = new HashMap<>();

    public DocumentMapper(TableMapping mapping, List<String> pkColumns, Naming naming, boolean pkKeepAsField,
                          ValueConverter converter) {
        this.mapping = mapping;
        this.pkColumns = List.copyOf(pkColumns);
        this.naming = naming;
        this.pkKeepAsField = pkKeepAsField;
        this.converter = converter;
    }

    public List<String> pkColumns() {
        return pkColumns;
    }

    /**
     * @param names   column names in tuple order
     * @param typeOids column type OIDs in tuple order
     * @param values  the tuple
     */
    public MappedRow map(List<String> names, int[] typeOids, List<Value> values) {
        LinkedHashMap<String, BsonValue> fields = new LinkedHashMap<>();
        Map<String, BsonValue> keyValues = new HashMap<>();
        boolean unchanged = false;
        for (int i = 0; i < names.size(); i++) {
            String column = names.get(i);
            Value value = values.get(i);
            if (value.isUnchanged()) {
                unchanged = true;
                continue;
            }
            ColumnSpec spec = spec(column);
            boolean isKey = pkColumns.contains(column);
            if (!spec.include() && !isKey) {
                continue;
            }
            BsonValue bson = converter.convert(typeOids[i], value.text(), spec.target());
            if (isKey) {
                keyValues.put(column, bson);
                if (!pkKeepAsField || !spec.include()) {
                    continue;
                }
            }
            fields.put(spec.dotted(), bson);
        }
        return new MappedRow(buildId(keyValues), fields, unchanged);
    }

    /** Text values of the primary key columns of a tuple (for the snapshot paging). */
    public List<String> pkTexts(List<String> names, List<Value> values) {
        List<String> texts = new ArrayList<>();
        for (String pk : pkColumns) {
            texts.add(values.get(names.indexOf(pk)).text());
        }
        return texts;
    }

    private BsonValue buildId(Map<String, BsonValue> keyValues) {
        if (keyValues.size() != pkColumns.size() || keyValues.containsValue(null)) {
            return null;
        }
        for (BsonValue value : keyValues.values()) {
            if (value.isNull()) {
                return null;
            }
        }
        if (pkColumns.size() == 1) {
            return keyValues.get(pkColumns.get(0));
        }
        BsonDocument id = new BsonDocument();
        for (String pk : pkColumns) {
            putPath(id, spec(pk).path(), keyValues.get(pk));
        }
        return id;
    }

    /** { _id: .., nested fields .. } */
    public static BsonDocument fullDocument(MappedRow row) {
        BsonDocument document = new BsonDocument("_id", row.id());
        row.fields().forEach((dotted, value) -> putPath(document, List.of(dotted.split("\\.")), value));
        return document;
    }

    /** Flat dotted fields (as updateDescription.updatedFields / $set expects them), without _id. */
    public static BsonDocument flatFields(Map<String, BsonValue> fields) {
        BsonDocument document = new BsonDocument();
        fields.forEach(document::put);
        return document;
    }

    static void putPath(BsonDocument target, List<String> path, BsonValue value) {
        BsonDocument current = target;
        for (int i = 0; i < path.size() - 1; i++) {
            BsonValue next = current.get(path.get(i));
            if (next == null) {
                BsonDocument child = new BsonDocument();
                current.put(path.get(i), child);
                current = child;
            } else if (next.isDocument()) {
                current = next.asDocument();
            } else {
                // "address" is a value AND "address.city" is mapped: keep both, flat
                current.put(String.join("_", path), value);
                return;
            }
        }
        current.put(path.get(path.size() - 1), value);
    }

    ColumnSpec spec(String column) {
        return specs.computeIfAbsent(column, this::buildSpec);
    }

    private ColumnSpec buildSpec(String column) {
        ColumnMapping explicit = mapping.columns().get(column);
        boolean isKey = pkColumns.contains(column);
        if (explicit != null) {
            List<String> path = explicit.mongoKey() == null ? List.of(defaultKey(column, naming))
                    : validPath(explicit.mongoKey(), column);
            return new ColumnSpec(column, path, explicit.targetType(), explicit.include());
        }
        boolean include = isKey || !"IGNORE".equals(mapping.unmappedPolicy());
        return new ColumnSpec(column, List.of(defaultKey(column, naming)), Target.AUTO, include);
    }

    /** mongo_key from the mapping table, checked against the MongoDB key rules; a bad key uses the default rule. */
    private List<String> validPath(String mongoKey, String column) {
        List<String> path = new ArrayList<>();
        for (String part : mongoKey.split("\\.", -1)) {
            if (part.isEmpty() || part.startsWith("$") || part.indexOf('\0') >= 0) {
                log.error("{}: mongo_key '{}' of column '{}' breaks the MongoDB key rules (empty part, '$' at start "
                        + "or \\0). Default rule is used", mapping.key(), mongoKey, column);
                return List.of(defaultKey(column, naming));
            }
            path.add(part);
        }
        if (path.get(0).equals("_id")) {
            log.error("{}: mongo_key '{}' of column '{}': _id is reserved for the primary key. Default rule is used",
                    mapping.key(), mongoKey, column);
            return List.of(defaultKey(column, naming));
        }
        return path;
    }

    /** Default rule for a column name, then made a valid MongoDB key. */
    static String defaultKey(String column, Naming naming) {
        String key = switch (naming) {
            case AS_IS -> column;
            case LOWER_CASE -> column.toLowerCase(Locale.ROOT);
            case CAMEL_CASE -> camelCase(column);
        };
        key = key.replace("\0", "").replace('.', '_');
        if (key.startsWith("$")) {
            key = "_" + key.substring(1);
        }
        if (key.isEmpty()) {
            key = "_col";
        }
        if (key.equals("_id")) {
            key = "_id_col";
        }
        return key;
    }

    /** station_name -> stationName, STATION_ID -> stationId, ID -> id, createdAt -> createdAt */
    static String camelCase(String column) {
        String[] parts = column.split("[_\\s-]+");
        StringBuilder sb = new StringBuilder();
        for (String part : parts) {
            if (part.isEmpty()) {
                continue;
            }
            boolean allUpper = part.equals(part.toUpperCase(Locale.ROOT));
            String word = allUpper || parts.length > 1 ? part.toLowerCase(Locale.ROOT) : part;
            if (sb.isEmpty()) {
                sb.append(Character.toLowerCase(word.charAt(0))).append(word.substring(1));
            } else {
                sb.append(Character.toUpperCase(word.charAt(0))).append(word.substring(1));
            }
        }
        return sb.isEmpty() ? column : sb.toString();
    }
}
