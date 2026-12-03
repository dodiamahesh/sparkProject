package com.de.pgcdc;

import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.bson.BsonDocument;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * End to end against a real PostgreSQL / EPAS with wal_level=logical, WITHOUT Kafka: the task is driven like
 * Kafka Connect drives it (poll, commitRecord, offset store). Creates its own database zz_pgcdc_it and drops it.
 *
 * Run:  set PGCDC_IT_ADMIN_URL=jdbc:postgresql://localhost:55432/postgres  (+ PGCDC_IT_USER, PGCDC_IT_PASSWORD)
 *       mvn test
 * Skipped when PGCDC_IT_ADMIN_URL is not set or the server does not have wal_level=logical.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PgMongoSourceTaskIT {

    private static final String ADMIN_URL = System.getenv("PGCDC_IT_ADMIN_URL");
    private static final String USER = System.getenv().getOrDefault("PGCDC_IT_USER", "postgres");
    private static final String PASSWORD = System.getenv().getOrDefault("PGCDC_IT_PASSWORD", "");
    private static final String DB = "zz_pgcdc_it";
    private static String dbUrl;

    /** Stands in for Kafka Connect's offset topic: the offset of the last record "sent". */
    private static final Map<Map<String, Object>, Map<String, Object>> offsetStore = new HashMap<>();
    private static PgMongoSourceTask task;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(ADMIN_URL != null, "PGCDC_IT_ADMIN_URL not set");
        try (Connection admin = DriverManager.getConnection(ADMIN_URL, USER, PASSWORD);
             Statement st = admin.createStatement()) {
            try (ResultSet rs = st.executeQuery("SHOW wal_level")) {
                rs.next();
                assumeTrue("logical".equals(rs.getString(1)), "wal_level is not logical");
            }
            dropEverything(st);
            st.execute("CREATE DATABASE " + DB);
        }
        dbUrl = ADMIN_URL.substring(0, ADMIN_URL.lastIndexOf('/') + 1) + DB;
        try (Connection c = DriverManager.getConnection(dbUrl, USER, PASSWORD); Statement st = c.createStatement()) {
            // meta tables (here in the same database as the source tables) + demo tables + demo mapping
            st.execute(Files.readString(Path.of("sql/meta/01_rdbms_mapping_tables.sql")));
            st.execute(Files.readString(Path.of("sql/source/02_demo_tables.sql")));
            st.execute(Files.readString(Path.of("sql/meta/02_demo_mapping.sql")));
        }
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (task != null) {
            task.stop();
        }
        if (ADMIN_URL == null) {
            return;
        }
        try (Connection admin = DriverManager.getConnection(ADMIN_URL, USER, PASSWORD);
             Statement st = admin.createStatement()) {
            Thread.sleep(500);
            dropEverything(st);
        }
    }

    private static void dropEverything(Statement st) throws Exception {
        st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'zz_it_slot' AND NOT active");
        st.execute("DROP DATABASE IF EXISTS " + DB + " WITH (FORCE)");
    }

    private static Map<String, String> config() {
        Map<String, String> config = new HashMap<>();
        config.put("source.jdbc.url", dbUrl);
        config.put("source.jdbc.user", USER);
        config.put("source.jdbc.password", PASSWORD);
        config.put("mapping.jdbc.url", dbUrl);
        config.put("mapping.jdbc.user", USER);
        config.put("mapping.jdbc.password", PASSWORD);
        config.put("mapping.refresh.interval.ms", "1000");
        config.put("slot.name", "zz_it_slot");
        config.put("publication.name", "zz_it_pub");
        config.put("snapshot.chunk.size", "2");      // several chunks for 3 rows
        config.put("poll.idle.ms", "50");
        config.put("status.interval.ms", "1000");
        return config;
    }

    private static PgMongoSourceTask startTask() {
        PgMongoSourceTask t = new PgMongoSourceTask();
        t.initialize(new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return config();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return new OffsetStorageReader() {
                    @Override
                    @SuppressWarnings("unchecked")
                    public <T> Map<String, Object> offset(Map<String, T> partition) {
                        return offsetStore.get((Map<String, Object>) partition);
                    }

                    @Override
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                        throw new UnsupportedOperationException();
                    }
                };
            }
        });
        t.start(config());
        return t;
    }

    /** Polls like Kafka Connect: every record is "sent" (commitRecord) and its offset stored. */
    private static List<BsonDocument> pollUntil(Predicate<List<BsonDocument>> done, long timeoutMs) throws Exception {
        List<BsonDocument> events = new ArrayList<>();
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            List<SourceRecord> records = task.poll();
            if (records != null) {
                for (SourceRecord record : records) {
                    events.add(BsonDocument.parse((String) record.value()));
                    task.commitRecord(record, null);
                    offsetStore.put(new HashMap<>(record.sourcePartition()), new HashMap<>(record.sourceOffset()));
                }
            }
            if (done.test(events)) {
                return events;
            }
        }
        throw new AssertionError("timeout, events so far: " + events);
    }

    private static void sql(String... statements) throws Exception {
        try (Connection c = DriverManager.getConnection(dbUrl, USER, PASSWORD); Statement st = c.createStatement()) {
            for (String s : statements) {
                st.execute(s);
            }
        }
    }

    private static long count(List<BsonDocument> events, String table, String op) {
        return events.stream().filter(e -> table.equals(e.getDocument("ns").getString("coll").getValue())
                && op.equals(e.getString("operationType").getValue())).count();
    }

    private static BsonDocument last(List<BsonDocument> events, String table, String op) {
        return events.stream().filter(e -> table.equals(e.getDocument("ns").getString("coll").getValue())
                && op.equals(e.getString("operationType").getValue())).reduce((a, b) -> b).orElseThrow();
    }

    @Test
    @Order(1)
    void snapshotCopiesExistingRows() throws Exception {
        task = startTask();
        List<BsonDocument> events = pollUntil(e -> count(e, "station", "insert") >= 3 && count(e, "station_owner", "insert") >= 2,
                30_000);
        BsonDocument s1 = events.stream().filter(e -> e.getDocument("documentKey").get("_id").equals(new org.bson.BsonInt32(1)))
                .findFirst().orElseThrow();
        assertTrue(s1.getDocument("_id").getBoolean("copyingData").getValue());
        assertEquals("RDBMS", s1.getString("dbType").getValue());
        assertEquals(DB, s1.getDocument("ns").getString("db").getValue());
        BsonDocument doc = s1.getDocument("fullDocument");
        assertEquals("Ahmedabad Central", doc.getString("name").getValue());               // mongo_key 'name'
        assertEquals("Ahmedabad", doc.getDocument("address").getString("city").getValue()); // nested
        assertEquals(150.5, doc.getDouble("capacityKw").getValue());                       // forced DOUBLE
        assertTrue(doc.get("createdAt").isDateTime());
        assertEquals(2, doc.getArray("tags").size());
        assertEquals(2, doc.getDocument("extra").getInt32("floors").getValue());

        BsonDocument owner = last(events, "station_owner", "insert");
        assertTrue(owner.getDocument("documentKey").get("_id").isDocument());              // composite key
        assertFalse(owner.getDocument("fullDocument").containsKey("notes"));               // include=false

        // 2 owner rows = exactly one chunk of 2: the next (empty) chunk marks the table DONE
        pollUntil(e -> snapshotStatus().equals("station=DONE/3,station_owner=DONE/2"), 30_000);
    }

    private static String snapshotStatus() {
        try (Connection c = DriverManager.getConnection(dbUrl, USER, PASSWORD); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT string_agg(source_table || '=' || snapshot_status || '/' || snapshot_rows, ',' "
                     + "ORDER BY source_table) FROM meta.rdbms_table_mapping")) {
            rs.next();
            return rs.getString(1);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean hasId(BsonDocument event, int id) {
        return event.containsKey("documentKey")
                && event.getDocument("documentKey").get("_id").equals(new org.bson.BsonInt32(id));
    }

    @Test
    @Order(2)
    void liveChanges() throws Exception {
        sql("INSERT INTO public.station (station_id, station_name, city) VALUES (4, 'Vadodara', 'Vadodara')",
            "UPDATE public.station SET station_name = 'Ahmedabad Main' WHERE station_id = 1",
            "UPDATE public.station_owner SET share_pct = 55 WHERE station_id = 1 AND owner_code = 'OWN-01'",
            "DELETE FROM public.station WHERE station_id = 2",
            "UPDATE public.station SET station_id = 30 WHERE station_id = 3",
            "TRUNCATE public.station_owner");
        List<BsonDocument> events = pollUntil(e -> count(e, "station_owner", "drop") >= 1, 30_000);

        BsonDocument insert = events.stream().filter(e -> hasId(e, 4)).findFirst().orElseThrow();
        assertEquals("insert", insert.getString("operationType").getValue());
        assertTrue(insert.isDateTime("wallTime"));
        assertTrue(insert.getDocument("_id").containsKey("_data"));

        BsonDocument update = events.stream().filter(e -> e.getString("operationType").getValue().equals("update")
                && e.getDocument("ns").getString("coll").getValue().equals("station")).findFirst().orElseThrow();
        assertEquals("Ahmedabad Main", update.getDocument("fullDocument").getString("name").getValue());

        // REPLICA IDENTITY FULL: only the changed field in updatedFields
        BsonDocument ownerUpdate = last(events, "station_owner", "update");
        assertEquals(List.of("sharePct"), List.copyOf(ownerUpdate.getDocument("updateDescription")
                .getDocument("updatedFields").keySet()));

        // delete of 2 and the primary key change 3 -> 30 (delete 3 + insert 30)
        assertEquals(2, count(events, "station", "delete"));
        assertTrue(events.stream().anyMatch(e -> e.getString("operationType").getValue().equals("insert") && hasId(e, 30)));
    }

    @Test
    @Order(3)
    void restartContinuesWithoutLoss() throws Exception {
        task.stop();
        sql("INSERT INTO public.station (station_id, station_name) VALUES (5, 'Bhavnagar')"); // while stopped
        task = startTask();
        List<BsonDocument> events = pollUntil(e -> e.stream().anyMatch(x -> hasId(x, 5)), 30_000);
        // no new snapshot after the restart (progress came back from the offsets)
        assertTrue(events.stream().noneMatch(e -> e.getDocument("_id").containsKey("copyingData")), events.toString());
    }

    @Test
    @Order(4)
    void newTableAddedWhileRunningGetsSnapshotAndLiveChanges() throws Exception {
        sql("CREATE TABLE public.station_type (type_code VARCHAR(10) PRIMARY KEY, type_name TEXT)",
            "INSERT INTO public.station_type VALUES ('FAST', 'Fast charger'), ('SLOW', 'Slow charger'), ('AC', 'AC')",
            "INSERT INTO meta.rdbms_table_mapping (source_table, mongo_collection) VALUES ('station_type', 'sql_station_type')");
        List<BsonDocument> events = pollUntil(e -> count(e, "station_type", "insert") >= 3, 30_000);
        assertEquals(3, events.stream().filter(e -> e.getDocument("_id").containsKey("copyingData")).count());

        sql("INSERT INTO public.station_type VALUES ('DC', 'DC fast')");
        events = pollUntil(e -> count(e, "station_type", "insert") >= 1, 30_000);
        assertEquals("DC", last(events, "station_type", "insert").getDocument("documentKey").getString("_id").getValue());

        try (Connection c = DriverManager.getConnection(dbUrl, USER, PASSWORD); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT destination, active FROM meta.cdc_collection_mapping "
                     + "WHERE source = 'station_type' AND db_type = 'SQL'")) {
            assertTrue(rs.next(), "trigger did not fill cdc_collection_mapping");
            assertEquals("sql_station_type", rs.getString(1));
        }
    }

    @Test
    @Order(5)
    void slotIsFlushedSoWalCanBeFreed() throws Exception {
        long before;
        try (Connection c = DriverManager.getConnection(dbUrl, USER, PASSWORD); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn")) {
            rs.next();
            before = rs.getLong(1);
        }
        sql("INSERT INTO public.station (station_id, station_name) VALUES (6, 'Jamnagar')");
        pollUntil(e -> count(e, "station", "insert") >= 1, 30_000);
        long end = System.currentTimeMillis() + 15_000;
        long confirmed = 0;
        while (System.currentTimeMillis() < end) {
            task.poll(); // sends the status (flushed LSN) to the server
            try (Connection c = DriverManager.getConnection(dbUrl, USER, PASSWORD); Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT confirmed_flush_lsn - '0/0'::pg_lsn FROM pg_replication_slots "
                         + "WHERE slot_name = 'zz_it_slot'")) {
                rs.next();
                confirmed = rs.getLong(1);
            }
            if (confirmed >= before) {
                break;
            }
        }
        assertTrue(confirmed >= before, "slot not flushed: confirmed=" + confirmed + " wal-before-insert=" + before);
    }
}
