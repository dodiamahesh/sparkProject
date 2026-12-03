package com.de.pgcdc;

import com.de.pgcdc.PgOutputDecoder.Begin;
import com.de.pgcdc.PgOutputDecoder.Commit;
import com.de.pgcdc.PgOutputDecoder.Delete;
import com.de.pgcdc.PgOutputDecoder.Insert;
import com.de.pgcdc.PgOutputDecoder.Relation;
import com.de.pgcdc.PgOutputDecoder.Truncate;
import com.de.pgcdc.PgOutputDecoder.Update;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PgOutputDecoderTest {

    /** Writes pgoutput messages byte by byte, like the server does. */
    private static final class Msg {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        final DataOutputStream out = new DataOutputStream(bytes);

        Msg b(char c) throws IOException { out.writeByte(c); return this; }
        Msg i16(int v) throws IOException { out.writeShort(v); return this; }
        Msg i32(int v) throws IOException { out.writeInt(v); return this; }
        Msg i64(long v) throws IOException { out.writeLong(v); return this; }
        Msg str(String s) throws IOException { out.write(s.getBytes(StandardCharsets.UTF_8)); out.writeByte(0); return this; }
        Msg text(String s) throws IOException {
            byte[] data = s.getBytes(StandardCharsets.UTF_8);
            out.writeByte('t'); out.writeInt(data.length); out.write(data); return this;
        }
        ByteBuffer buffer() { return ByteBuffer.wrap(bytes.toByteArray()); }
    }

    @Test
    void beginAndCommit() throws IOException {
        // 2026-01-01T00:00:00Z = 1767225600000 ms; PostgreSQL micros since 2000-01-01
        long pgMicros = (1_767_225_600_000L - 946_684_800_000L) * 1000L;
        Begin begin = (Begin) PgOutputDecoder.decode(new Msg().b('B').i64(0x16B3748L).i64(pgMicros).i32(735).buffer());
        assertEquals(0x16B3748L, begin.finalLsn());
        assertEquals(1_767_225_600_000L, begin.commitTimeMillis());
        assertEquals(735, begin.xid());

        Commit commit = (Commit) PgOutputDecoder.decode(
                new Msg().b('C').b((char) 0).i64(0x16B3748L).i64(0x16B3780L).i64(pgMicros).buffer());
        assertEquals(0x16B3780L, commit.endLsn());
    }

    @Test
    void relationInsertUpdateDelete() throws IOException {
        Relation relation = (Relation) PgOutputDecoder.decode(new Msg().b('R').i32(16400).str("public").str("station")
                .b('d').i16(2)
                .b((char) 1).str("station_id").i32(23).i32(-1)
                .b((char) 0).str("station_name").i32(1043).i32(104)
                .buffer());
        assertEquals("station", relation.table());
        assertTrue(relation.columns().get(0).key());
        assertEquals(1043, relation.columns().get(1).typeOid());

        Insert insert = (Insert) PgOutputDecoder.decode(new Msg().b('I').i32(16400).b('N').i16(2)
                .text("7").text("Vadodara àé").buffer());
        assertEquals("Vadodara àé", insert.newTuple().get(1).text());

        // REPLICA IDENTITY FULL update: old row 'O', new row with an unchanged TOAST column 'u'
        Update update = (Update) PgOutputDecoder.decode(new Msg().b('U').i32(16400)
                .b('O').i16(2).text("7").text("old")
                .b('N').i16(2).text("7").b('u').buffer());
        assertEquals('O', update.oldKind());
        assertEquals("old", update.oldTuple().get(1).text());
        assertTrue(update.newTuple().get(1).isUnchanged());

        Update simple = (Update) PgOutputDecoder.decode(new Msg().b('U').i32(16400)
                .b('N').i16(2).text("7").b('n').buffer());
        assertNull(simple.oldTuple());
        assertTrue(simple.newTuple().get(1).isNull());

        Delete delete = (Delete) PgOutputDecoder.decode(new Msg().b('D').i32(16400).b('K').i16(2)
                .text("7").b('n').buffer());
        assertEquals("7", delete.oldTuple().get(0).text());
    }

    @Test
    void truncateAndIgnored() throws IOException {
        Truncate truncate = (Truncate) PgOutputDecoder.decode(new Msg().b('T').i32(2).b((char) 0).i32(1).i32(2).buffer());
        assertEquals(List.of(1, 2), truncate.relationIds());
        assertInstanceOf(PgOutputDecoder.Ignored.class, PgOutputDecoder.decode(new Msg().b('O').i64(1).str("x").buffer()));
    }
}
