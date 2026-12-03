package com.de.pgcdc;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Decodes the messages of the built-in "pgoutput" logical decoding plugin (protocol version 1, text values).
 * Message layout: https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html
 *
 * Only the relative get methods of the buffer are used, so it works for a sliced or a positioned buffer.
 */
public final class PgOutputDecoder {

    /** Microseconds between 1970-01-01 and 2000-01-01 (PostgreSQL epoch). */
    private static final long PG_EPOCH_OFFSET_MICROS = 946_684_800_000_000L;

    private PgOutputDecoder() {
    }

    public sealed interface Message permits Begin, Commit, Relation, Insert, Update, Delete, Truncate, Ignored { }

    /** @param finalLsn LSN of the commit record, commitTimeMillis = epoch millis */
    public record Begin(long finalLsn, long commitTimeMillis, int xid) implements Message { }

    public record Commit(long commitLsn, long endLsn, long commitTimeMillis) implements Message { }

    /** @param key true = part of the replica identity (normally the primary key) */
    public record Column(String name, int typeOid, int typeMod, boolean key) { }

    public record Relation(int relationId, String schema, String table, char replicaIdentity, List<Column> columns)
            implements Message { }

    /**
     * One column value of a tuple. kind: 'n' = NULL, 'u' = unchanged TOASTed value (not sent), 't' = text.
     */
    public record Value(char kind, String text) {
        public static final Value NULL = new Value('n', null);
        public static final Value UNCHANGED = new Value('u', null);

        public boolean isNull() {
            return kind == 'n';
        }

        public boolean isUnchanged() {
            return kind == 'u';
        }
    }

    public record Insert(int relationId, List<Value> newTuple) implements Message { }

    /**
     * @param oldKind  'K' = old key only (key changed), 'O' = old full row (REPLICA IDENTITY FULL), 0 = no old tuple
     */
    public record Update(int relationId, char oldKind, List<Value> oldTuple, List<Value> newTuple) implements Message { }

    /** @param oldKind 'K' = key columns only (others are NULL), 'O' = full old row */
    public record Delete(int relationId, char oldKind, List<Value> oldTuple) implements Message { }

    public record Truncate(List<Integer> relationIds) implements Message { }

    /** Origin, Type, logical Message ...: not needed. */
    public record Ignored(char type) implements Message { }

    public static Message decode(ByteBuffer buffer) {
        char type = (char) buffer.get();
        switch (type) {
            case 'B': {
                long finalLsn = buffer.getLong();
                long commitTime = toEpochMillis(buffer.getLong());
                int xid = buffer.getInt();
                return new Begin(finalLsn, commitTime, xid);
            }
            case 'C': {
                buffer.get(); // flags, unused
                long commitLsn = buffer.getLong();
                long endLsn = buffer.getLong();
                long commitTime = toEpochMillis(buffer.getLong());
                return new Commit(commitLsn, endLsn, commitTime);
            }
            case 'R': {
                int relationId = buffer.getInt();
                String schema = readString(buffer);
                String table = readString(buffer);
                char replicaIdentity = (char) buffer.get();
                int count = buffer.getShort();
                List<Column> columns = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    boolean key = (buffer.get() & 1) == 1;
                    String name = readString(buffer);
                    int typeOid = buffer.getInt();
                    int typeMod = buffer.getInt();
                    columns.add(new Column(name, typeOid, typeMod, key));
                }
                return new Relation(relationId, schema, table, replicaIdentity, columns);
            }
            case 'I': {
                int relationId = buffer.getInt();
                expect(buffer, 'N');
                return new Insert(relationId, readTuple(buffer));
            }
            case 'U': {
                int relationId = buffer.getInt();
                char next = (char) buffer.get();
                char oldKind = 0;
                List<Value> oldTuple = null;
                if (next == 'K' || next == 'O') {
                    oldKind = next;
                    oldTuple = readTuple(buffer);
                    next = (char) buffer.get();
                }
                if (next != 'N') {
                    throw new IllegalStateException("Update message: expected 'N', got '" + next + "'");
                }
                return new Update(relationId, oldKind, oldTuple, readTuple(buffer));
            }
            case 'D': {
                int relationId = buffer.getInt();
                char oldKind = (char) buffer.get();
                if (oldKind != 'K' && oldKind != 'O') {
                    throw new IllegalStateException("Delete message: expected 'K' or 'O', got '" + oldKind + "'");
                }
                return new Delete(relationId, oldKind, readTuple(buffer));
            }
            case 'T': {
                int count = buffer.getInt();
                buffer.get(); // options (CASCADE / RESTART IDENTITY), unused
                List<Integer> ids = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    ids.add(buffer.getInt());
                }
                return new Truncate(ids);
            }
            default:
                return new Ignored(type);
        }
    }

    private static List<Value> readTuple(ByteBuffer buffer) {
        int count = buffer.getShort();
        List<Value> values = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            char kind = (char) buffer.get();
            switch (kind) {
                case 'n' -> values.add(Value.NULL);
                case 'u' -> values.add(Value.UNCHANGED);
                case 't' -> {
                    byte[] bytes = new byte[buffer.getInt()];
                    buffer.get(bytes);
                    values.add(new Value('t', new String(bytes, StandardCharsets.UTF_8)));
                }
                default -> throw new IllegalStateException("Unknown tuple value kind '" + kind + "' (binary mode is not used)");
            }
        }
        return values;
    }

    private static void expect(ByteBuffer buffer, char expected) {
        char actual = (char) buffer.get();
        if (actual != expected) {
            throw new IllegalStateException("Expected '" + expected + "', got '" + actual + "'");
        }
    }

    /** Null-terminated UTF-8 string. */
    private static String readString(ByteBuffer buffer) {
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        byte b;
        while ((b = buffer.get()) != 0) {
            bytes.write(b);
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }

    static long toEpochMillis(long pgMicros) {
        return (pgMicros + PG_EPOCH_OFFSET_MICROS) / 1000L;
    }
}
