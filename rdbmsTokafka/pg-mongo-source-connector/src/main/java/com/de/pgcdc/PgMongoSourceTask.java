package com.de.pgcdc;

import com.de.pgcdc.ChangeEventBuilder.Position;
import com.de.pgcdc.DocumentMapper.MappedRow;
import com.de.pgcdc.DocumentMapper.Naming;
import com.de.pgcdc.MappingRepository.TableMapping;
import com.de.pgcdc.PgOutputDecoder.Begin;
import com.de.pgcdc.PgOutputDecoder.Column;
import com.de.pgcdc.PgOutputDecoder.Commit;
import com.de.pgcdc.PgOutputDecoder.Delete;
import com.de.pgcdc.PgOutputDecoder.Insert;
import com.de.pgcdc.PgOutputDecoder.Message;
import com.de.pgcdc.PgOutputDecoder.Relation;
import com.de.pgcdc.PgOutputDecoder.Truncate;
import com.de.pgcdc.PgOutputDecoder.Update;
import com.de.pgcdc.PgOutputDecoder.Value;
import com.de.pgcdc.SourceCatalog.SlotInfo;
import com.de.pgcdc.SourceCatalog.TableInfo;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * The work of the connector. Every poll():
 * <pre>
 *   1. every mapping.refresh.interval.ms: read the mapping tables again (new table -> added to the publication,
 *      snapshot planned)
 *   2. read the live changes from the replication slot (pgoutput) -> insert / update / delete / drop events
 *   3. one snapshot chunk of a table that still needs its existing rows -> copyingData insert events
 *   4. tell the slot how far everything is safely in Kafka (flushed LSN), so the WAL can be freed
 * </pre>
 *
 * Why existing rows + live changes give the right result (same idea as the MongoDB connector's copy_existing):
 * a table is added to the publication BEFORE its rows are read. A chunk is read "now" and sent at the current
 * stream position; every change committed after that position is sent after the chunk. So the last event of a row
 * in Kafka is always its newest state. Some rows can come twice; the subscriber writes by _id, so that is harmless.
 *
 * Kafka Connect offset (one source partition per database + slot):
 * <pre>
 *   lsn  = final LSN of the last transaction that was completely sent (restart point)
 *   tx   = final LSN of the transaction of this record (for the slot flush bookkeeping)
 *   snap = JSON with the snapshot progress per table: {"public.station": {"v":1,"done":false,"pk":["5000"],"rows":5000}}
 * </pre>
 */
public class PgMongoSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(PgMongoSourceTask.class);

    /** Snapshot progress of one table (version = rdbms_table_mapping.snapshot_version it belongs to). */
    static final class SnapState {
        int version;
        boolean done;
        List<String> lastPk;
        long rows;
        boolean inactive;

        SnapState(int version) {
            this.version = version;
        }
    }

    /** An active, usable table: its mapping, its structure and its mapper. */
    record ActiveTable(TableMapping mapping, TableInfo info, DocumentMapper mapper) { }

    private PgMongoConnectorConfig config;
    private MappingRepository mappingRepository;
    private TypeRegistry types;
    private ValueConverter converter;
    private ChangeEventBuilder events;
    private Map<String, Object> sourcePartition;

    private String sourceUrl;
    private String sourceUser;
    private String sourcePassword;
    private Connection sql;
    private Connection replicationConnection;
    private PGReplicationStream stream;
    private volatile boolean stopping;

    private String topic;
    private String slotName;
    private String publication;
    private boolean manageTables;
    private boolean keyIsDocumentKey;
    private boolean truncateAsDrop;
    private Naming naming;
    private boolean pkKeepAsField;
    private int chunkSize;
    private int maxRecords;
    private long idleMillis;
    private long refreshMillis;
    private long nextRefreshAt;

    /** key "schema.table" -> active table */
    private Map<String, ActiveTable> tables = new HashMap<>();
    /** last status written per mapping id (so the same error is not written again every refresh) */
    private final Map<Long, String> lastStatus = new HashMap<>();
    private final Map<Integer, Relation> relations = new HashMap<>();
    private final Map<String, SnapState> snapshots = new LinkedHashMap<>();
    private String snapJson = "{}";

    private final TxTracker tracker = new TxTracker();
    private long lastCompleteLsn;
    private long lastFlushedLsn;
    private Begin currentTx;
    private int sequence;

    @Override
    public String version() {
        return PgMongoSourceConnector.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        config = new PgMongoConnectorConfig(props);
        topic = config.getString(PgMongoConnectorConfig.TOPIC);
        slotName = config.getString(PgMongoConnectorConfig.SLOT_NAME);
        publication = config.getString(PgMongoConnectorConfig.PUBLICATION_NAME);
        manageTables = config.getBoolean(PgMongoConnectorConfig.PUBLICATION_MANAGE);
        keyIsDocumentKey = "DOCUMENT_KEY".equals(config.getString(PgMongoConnectorConfig.KEY_FORMAT));
        truncateAsDrop = "drop".equals(config.getString(PgMongoConnectorConfig.TRUNCATE_EVENT));
        naming = Naming.valueOf(config.getString(PgMongoConnectorConfig.KEY_NAMING));
        pkKeepAsField = config.getBoolean(PgMongoConnectorConfig.PK_KEEP_AS_FIELD);
        chunkSize = config.getInt(PgMongoConnectorConfig.SNAPSHOT_CHUNK_SIZE);
        maxRecords = config.getInt(PgMongoConnectorConfig.POLL_MAX_RECORDS);
        idleMillis = config.getLong(PgMongoConnectorConfig.POLL_IDLE_MS);
        refreshMillis = config.getLong(PgMongoConnectorConfig.MAPPING_REFRESH_MS);
        sourceUrl = config.getString(PgMongoConnectorConfig.SOURCE_JDBC_URL);
        sourceUser = config.getString(PgMongoConnectorConfig.SOURCE_JDBC_USER);
        sourcePassword = config.password(PgMongoConnectorConfig.SOURCE_JDBC_PASSWORD);
        mappingRepository = new MappingRepository(
                config.getString(PgMongoConnectorConfig.MAPPING_JDBC_URL),
                config.getString(PgMongoConnectorConfig.MAPPING_JDBC_USER),
                config.password(PgMongoConnectorConfig.MAPPING_JDBC_PASSWORD),
                config.tableName(PgMongoConnectorConfig.MAPPING_TABLE_TABLE),
                config.tableName(PgMongoConnectorConfig.MAPPING_COLUMN_TABLE));

        try {
            sql = DriverManager.getConnection(sourceUrl, sourceUser, sourcePassword);
            sql.setAutoCommit(true);
            String dbName = SourceCatalog.currentDatabase(sql);
            String nsDb = config.getString(PgMongoConnectorConfig.NS_DB);
            events = new ChangeEventBuilder(nsDb.isBlank() ? dbName : nsDb, config.getString(PgMongoConnectorConfig.DB_TYPE));
            types = TypeRegistry.load(sql);
            converter = new ValueConverter(types, ZoneId.of(config.getString(PgMongoConnectorConfig.TIMESTAMP_ZONE)));
            sourcePartition = Map.of("db", dbName, "slot", slotName);

            prepareReplication();
            refreshMappings();
            openStream();
            log.info("Started: db={}, slot={}, publication={}, topic={}, resume LSN={}, {} active table(s)",
                    dbName, slotName, publication, topic, LogSequenceNumber.valueOf(lastCompleteLsn), tables.size());
        } catch (SQLException e) {
            closeQuietly();
            throw new ConnectException("Cannot start: " + e.getMessage(), e);
        }
    }

    /** Publication + slot, and the restart point from the Kafka Connect offsets. */
    private void prepareReplication() throws SQLException {
        if (!SourceCatalog.publicationExists(sql, publication)) {
            if (!manageTables) {
                throw new ConnectException("Publication '" + publication + "' does not exist. Create it "
                        + "(sql/source/01_source_setup.sql) or set publication.manage=true");
            }
            SourceCatalog.createPublication(sql, publication);
            log.info("Publication '{}' created", publication);
        }

        Map<String, Object> offset = context.offsetStorageReader().offset(sourcePartition);
        boolean hasOffset = offset != null && offset.get("lsn") != null;
        SlotInfo slot = SourceCatalog.slot(sql, slotName);
        if (slot == null) {
            if (hasOffset) {
                String policy = config.getString(PgMongoConnectorConfig.SLOT_MISSING_POLICY);
                if (!"RECREATE_AND_RESNAPSHOT".equals(policy)) {
                    throw new ConnectException("Replication slot '" + slotName + "' is missing, but this connector "
                            + "already has offsets (LSN " + LogSequenceNumber.valueOf(toLong(offset.get("lsn")))
                            + "). Changes since then may be lost (failover? slot dropped?). Either restore the slot, or set "
                            + "slot.missing.policy=RECREATE_AND_RESNAPSHOT to create a new slot and copy all tables again");
                }
                log.warn("Slot '{}' is missing: creating a new one and copying ALL tables again "
                        + "(slot.missing.policy=RECREATE_AND_RESNAPSHOT)", slotName);
                offset = null;
                hasOffset = false;
            }
            long created = SourceCatalog.createSlot(sql, slotName);
            log.info("Replication slot '{}' (pgoutput) created at {}", slotName, LogSequenceNumber.valueOf(created));
            slot = new SlotInfo("pgoutput", created, false);
        } else if (!"pgoutput".equals(slot.plugin())) {
            throw new ConnectException("Slot '" + slotName + "' uses plugin '" + slot.plugin() + "', pgoutput is needed");
        }

        if (hasOffset) {
            lastCompleteLsn = toLong(offset.get("lsn"));
            readSnapshotState((String) offset.get("snap"));
        } else {
            lastCompleteLsn = slot.confirmedFlushLsn();
        }
        lastFlushedLsn = 0;
    }

    /** Opens the replication connection and starts streaming at the restart point. */
    private void openStream() throws SQLException {
        Properties props = new Properties();
        PGProperty.USER.set(props, sourceUser);
        PGProperty.PASSWORD.set(props, sourcePassword);
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "10");
        PGProperty.REPLICATION.set(props, "database");
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");
        replicationConnection = DriverManager.getConnection(sourceUrl, props);
        PGConnection pg = replicationConnection.unwrap(PGConnection.class);
        stream = pg.getReplicationAPI().replicationStream().logical()
                .withSlotName(slotName)
                .withSlotOption("proto_version", "1")
                .withSlotOption("publication_names", publication)
                .withStartPosition(lastCompleteLsn == 0 ? LogSequenceNumber.INVALID_LSN : LogSequenceNumber.valueOf(lastCompleteLsn))
                .withStatusInterval(config.getInt(PgMongoConnectorConfig.STATUS_INTERVAL_MS), TimeUnit.MILLISECONDS)
                .start();
        relations.clear();
        currentTx = null;
        tracker.dropOpen();
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (stopping) {
            return null;
        }
        List<SourceRecord> records = new ArrayList<>();
        try {
            if (stream == null) {
                reconnect(); // after an error
            }
            if (System.currentTimeMillis() >= nextRefreshAt) {
                refreshMappings();
            }
            readChanges(records);
            if (records.size() < maxRecords) {
                snapshotChunk(records);
            }
            reportFlushed();
        } catch (SQLException e) {
            if (stopping) {
                return null;
            }
            log.warn("Source database error, the stream is opened again on the next poll: {}", e.getMessage());
            closeStream();
            if (records.isEmpty()) {
                Thread.sleep(Math.max(idleMillis, 1_000));
                throw new RetriableException(e);
            }
            return records; // what was read so far is fine: offsets point before the open transaction
        }
        if (records.isEmpty()) {
            Thread.sleep(idleMillis);
            return null;
        }
        return records;
    }

    /** Opens the SQL connection again when it is broken, then the replication stream. */
    private void reconnect() throws SQLException {
        if (sql == null || !sql.isValid(5)) {
            try {
                if (sql != null) {
                    sql.close();
                }
            } catch (SQLException ignored) {
                // it is broken anyway
            }
            sql = DriverManager.getConnection(sourceUrl, sourceUser, sourcePassword);
            sql.setAutoCommit(true);
        }
        if (SourceCatalog.slot(sql, slotName) == null) {
            throw new ConnectException("Replication slot '" + slotName + "' disappeared while running (failover? dropped?). "
                    + "Restart the connector; see slot.missing.policy");
        }
        openStream();
        log.info("Replication stream opened again at {}", LogSequenceNumber.valueOf(lastCompleteLsn));
    }

    // ------------------------------------------------------------------ mappings

    /** Reads the mapping tables again and prepares the tables (publication, snapshot plan). */
    void refreshMappings() throws SQLException {
        nextRefreshAt = System.currentTimeMillis() + refreshMillis;
        List<TableMapping> mappings;
        try {
            mappings = mappingRepository.loadActive();
        } catch (RuntimeException e) {
            log.warn("Mapping tables could not be read, keeping the {} known table(s): {}", tables.size(), e.getMessage());
            return;
        }
        Map<String, ActiveTable> next = new HashMap<>();
        boolean snapChanged = false;
        for (TableMapping mapping : mappings) {
            TableInfo info = SourceCatalog.loadTable(sql, mapping.schema(), mapping.table());
            if (info == null) {
                status(mapping, "FAILED", null, "table " + mapping.key() + " does not exist in the source database");
                continue;
            }
            if (info.pkColumns().isEmpty()) {
                // a table without key in a publication would make UPDATE/DELETE fail in the SOURCE: never add it
                status(mapping, "FAILED", null, "table " + mapping.key() + " has no primary key (needed for _id)");
                continue;
            }
            if (!SourceCatalog.inPublication(sql, publication, mapping.schema(), mapping.table())) {
                if (!manageTables) {
                    status(mapping, "FAILED", null, "table not in publication " + publication
                            + " (publication.manage=false): ALTER PUBLICATION " + publication + " ADD TABLE " + mapping.key());
                    continue;
                }
                SourceCatalog.addToPublication(sql, publication, mapping.schema(), mapping.table());
                log.info("{} added to publication {}", mapping.key(), publication);
            }
            if (info.replicaIdentity() == 'n') {
                log.warn("{}: REPLICA IDENTITY NOTHING, deletes cannot be captured. Use DEFAULT or FULL", mapping.key());
            }
            DocumentMapper mapper = new DocumentMapper(mapping, info.pkColumns(), naming, pkKeepAsField, converter);
            next.put(mapping.key(), new ActiveTable(mapping, info, mapper));
            snapChanged |= planSnapshot(mapping);
        }
        // tables that became inactive: their changes are not sent from now on; copy them again when active again
        for (Map.Entry<String, SnapState> entry : snapshots.entrySet()) {
            if (!next.containsKey(entry.getKey()) && !entry.getValue().inactive) {
                entry.getValue().inactive = true;
                snapChanged = true;
                log.info("{} is not active (or not mapped) any more: its changes are skipped", entry.getKey());
            }
        }
        if (snapChanged) {
            snapJson = writeSnapshotState();
        }
        tables = next;
    }

    /** @return true when the snapshot state changed */
    private boolean planSnapshot(TableMapping mapping) {
        SnapState state = snapshots.get(mapping.key());
        if (!"INITIAL".equals(mapping.snapshotMode())) {
            if (state == null) {
                snapshots.put(mapping.key(), skipped(mapping.snapshotVersion()));
                status(mapping, "SKIPPED", 0L, "snapshot_mode=NEVER: only new changes");
                return true;
            }
            if (state.inactive) {
                state.inactive = false;
                return true;
            }
            return false;
        }
        if (state == null || state.version < mapping.snapshotVersion() || state.inactive) {
            String reason = state == null ? "new table" : state.inactive ? "active again" : "snapshot_version raised";
            snapshots.put(mapping.key(), new SnapState(mapping.snapshotVersion()));
            status(mapping, "PENDING", 0L, "snapshot planned (" + reason + ")");
            log.info("{}: snapshot of the existing rows planned ({})", mapping.key(), reason);
            return true;
        }
        return false;
    }

    private static SnapState skipped(int version) {
        SnapState state = new SnapState(version);
        state.done = true;
        return state;
    }

    private void status(TableMapping mapping, String status, Long rows, String message) {
        String text = status + "|" + message;
        if (text.equals(lastStatus.get(mapping.id())) && !"RUNNING".equals(status)) {
            return;
        }
        lastStatus.put(mapping.id(), text);
        if ("FAILED".equals(status)) {
            log.error("{}: {}", mapping.key(), message);
        }
        mappingRepository.updateStatus(mapping.id(), status, rows, message);
    }

    // ------------------------------------------------------------------ live changes

    private void readChanges(List<SourceRecord> records) throws SQLException {
        while (records.size() < maxRecords) {
            ByteBuffer buffer = stream.readPending();
            if (buffer == null) {
                return;
            }
            handle(PgOutputDecoder.decode(buffer), records);
        }
    }

    void handle(Message message, List<SourceRecord> records) throws SQLException {
        if (message instanceof Begin begin) {
            currentTx = begin;
            sequence = 0;
            tracker.begin(begin.finalLsn());
        } else if (message instanceof Commit) {
            if (currentTx != null) {
                tracker.closed(currentTx.finalLsn());
                lastCompleteLsn = Math.max(lastCompleteLsn, currentTx.finalLsn());
            }
            currentTx = null;
        } else if (message instanceof Relation relation) {
            relations.put(relation.relationId(), relation);
            for (Column column : relation.columns()) {
                if (!types.knows(column.typeOid())) {
                    types.reload(sql); // a type created after the start
                    break;
                }
            }
        } else if (message instanceof Insert insert) {
            ActiveTable table = tableOf(insert.relationId());
            if (table != null) {
                onInsert(table, relations.get(insert.relationId()), insert, records);
            }
        } else if (message instanceof Update update) {
            ActiveTable table = tableOf(update.relationId());
            if (table != null) {
                onUpdate(table, relations.get(update.relationId()), update, records);
            }
        } else if (message instanceof Delete delete) {
            ActiveTable table = tableOf(delete.relationId());
            if (table != null) {
                onDelete(table, relations.get(delete.relationId()), delete, records);
            }
        } else if (message instanceof Truncate truncate) {
            for (int relationId : truncate.relationIds()) {
                ActiveTable table = tableOf(relationId);
                if (table == null) {
                    continue;
                }
                if (truncateAsDrop) {
                    emit(records, table, events.drop(nextPosition(), table.mapping().table()), null);
                } else {
                    log.warn("{} was truncated: skipped (truncate.event=skip)", table.mapping().key());
                }
            }
        }
    }

    private ActiveTable tableOf(int relationId) {
        Relation relation = relations.get(relationId);
        return relation == null ? null : tables.get(relation.schema() + "." + relation.table());
    }

    private void onInsert(ActiveTable table, Relation relation, Insert insert, List<SourceRecord> records) {
        MappedRow row = map(table, relation, insert.newTuple());
        if (row.id() == null) {
            log.error("{}: insert without primary key value, skipped", table.mapping().key());
            return;
        }
        emit(records, table, events.insert(nextPosition(), table.mapping().table(), row.id(),
                DocumentMapper.fullDocument(row)), row.id());
    }

    private void onUpdate(ActiveTable table, Relation relation, Update update, List<SourceRecord> records) {
        List<Value> newTuple = update.newTuple();
        MappedRow oldRow = update.oldTuple() == null ? null : map(table, relation, update.oldTuple());
        if (update.oldKind() == 'O') {
            // REPLICA IDENTITY FULL: values not sent (unchanged TOAST) are taken from the old row
            newTuple = fillUnchanged(newTuple, update.oldTuple());
        }
        MappedRow newRow = map(table, relation, newTuple);
        if (newRow.id() == null) {
            log.error("{}: update without primary key value, skipped", table.mapping().key());
            return;
        }
        String coll = table.mapping().table();

        if (oldRow != null && oldRow.id() != null && !oldRow.id().equals(newRow.id())) {
            // primary key changed: the old document is gone, the new one is a new insert
            emit(records, table, events.delete(nextPosition(), coll, oldRow.id()), oldRow.id());
            if (newRow.unchanged()) {
                log.warn("{}: primary key changed and some big (TOAST) columns were not sent; set REPLICA IDENTITY FULL "
                        + "to get them", table.mapping().key());
            }
            emit(records, table, events.insert(nextPosition(), coll, newRow.id(), DocumentMapper.fullDocument(newRow)),
                    newRow.id());
            return;
        }

        if (newRow.unchanged()) {
            // not the whole row is known: only $set the columns that were sent (fullDocument omitted)
            emit(records, table, events.update(nextPosition(), coll, newRow.id(), null,
                    DocumentMapper.flatFields(newRow.fields())), newRow.id());
            return;
        }
        LinkedHashMap<String, BsonValue> changed = newRow.fields();
        if (oldRow != null && update.oldKind() == 'O') {
            changed = new LinkedHashMap<>();
            for (Map.Entry<String, BsonValue> field : newRow.fields().entrySet()) {
                if (!Objects.equals(field.getValue(), oldRow.fields().get(field.getKey()))) {
                    changed.put(field.getKey(), field.getValue());
                }
            }
        }
        emit(records, table, events.update(nextPosition(), coll, newRow.id(), DocumentMapper.fullDocument(newRow),
                DocumentMapper.flatFields(changed)), newRow.id());
    }

    private void onDelete(ActiveTable table, Relation relation, Delete delete, List<SourceRecord> records) {
        MappedRow oldRow = map(table, relation, delete.oldTuple());
        if (oldRow.id() == null) {
            log.error("{}: delete without primary key value (REPLICA IDENTITY?), skipped", table.mapping().key());
            return;
        }
        emit(records, table, events.delete(nextPosition(), table.mapping().table(), oldRow.id()), oldRow.id());
    }

    private static List<Value> fillUnchanged(List<Value> newTuple, List<Value> oldTuple) {
        List<Value> filled = new ArrayList<>(newTuple);
        for (int i = 0; i < filled.size(); i++) {
            if (filled.get(i).isUnchanged() && i < oldTuple.size() && !oldTuple.get(i).isUnchanged()) {
                filled.set(i, oldTuple.get(i));
            }
        }
        return filled;
    }

    private MappedRow map(ActiveTable table, Relation relation, List<Value> tuple) {
        List<String> names = new ArrayList<>(relation.columns().size());
        int[] oids = new int[relation.columns().size()];
        for (int i = 0; i < relation.columns().size(); i++) {
            names.add(relation.columns().get(i).name());
            oids[i] = relation.columns().get(i).typeOid();
        }
        return table.mapper().map(names, oids, tuple);
    }

    private Position nextPosition() {
        if (currentTx == null) {
            return new Position(lastCompleteLsn, 0, ++sequence, System.currentTimeMillis());
        }
        return new Position(currentTx.finalLsn(), currentTx.xid(), ++sequence, currentTx.commitTimeMillis());
    }

    /** One live change record. */
    private void emit(List<SourceRecord> records, ActiveTable table, BsonDocument event, BsonValue id) {
        Map<String, Object> offset = new HashMap<>();
        offset.put("lsn", lastCompleteLsn);
        offset.put("snap", snapJson);
        Long tx = currentTx == null ? null : currentTx.finalLsn();
        if (tx != null) {
            offset.put("tx", tx);
            tracker.emitted(tx);
        }
        long timestamp = currentTx == null ? System.currentTimeMillis() : currentTx.commitTimeMillis();
        records.add(record(offset, event, id, timestamp));
    }

    private SourceRecord record(Map<String, Object> offset, BsonDocument event, BsonValue id, long timestamp) {
        String key;
        if (keyIsDocumentKey) {
            key = id == null ? ChangeEventBuilder.toJson(new BsonDocument("ns", event.get("ns")))
                    : ChangeEventBuilder.toJson(new BsonDocument("_id", id));
        } else {
            key = ChangeEventBuilder.toJson(new BsonDocument("_id", event.get("_id")));
        }
        return new SourceRecord(sourcePartition, offset, topic, null, Schema.STRING_SCHEMA, key,
                Schema.STRING_SCHEMA, ChangeEventBuilder.toJson(event), timestamp);
    }

    @Override
    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        Object tx = record.sourceOffset().get("tx");
        if (tx != null) {
            tracker.acked(toLong(tx));
        }
    }

    /** Tells the server up to where everything is in Kafka (it frees the WAL before that). */
    private void reportFlushed() throws SQLException {
        Long flushable = tracker.takeFlushable();
        long target = flushable == null ? 0 : flushable;
        if (currentTx == null && tracker.isEmpty()) {
            // nothing open and nothing waiting for Kafka: everything received so far is safe
            target = Math.max(target, stream.getLastReceiveLSN().asLong());
        }
        if (target > lastFlushedLsn) {
            LogSequenceNumber lsn = LogSequenceNumber.valueOf(target);
            stream.setFlushedLSN(lsn);
            stream.setAppliedLSN(lsn);
            lastFlushedLsn = target;
        }
    }

    // ------------------------------------------------------------------ snapshot

    /** Reads ONE chunk of the first table that still needs its existing rows. */
    private void snapshotChunk(List<SourceRecord> records) throws SQLException {
        for (Map.Entry<String, SnapState> entry : snapshots.entrySet()) {
            SnapState state = entry.getValue();
            ActiveTable table = tables.get(entry.getKey());
            if (state.done || state.inactive || table == null) {
                continue;
            }
            if (state.lastPk == null && state.rows == 0) {
                status(table.mapping(), "RUNNING", 0L, "copying existing rows");
            }
            // the structure may have changed since the last refresh (new column)
            TableInfo info = SourceCatalog.loadTable(sql, table.info().schema(), table.info().table());
            if (info == null) {
                return;
            }
            List<List<Value>> rows = SourceCatalog.readChunk(sql, info, state.lastPk, chunkSize);
            List<String> names = info.columnNames();
            int[] oids = info.typeOids();

            // all records of the chunk carry the OLD progress; only the last one the new progress. Kafka Connect
            // stores an offset only when all records before it are in Kafka, so a crash never skips rows.
            Map<String, Object> before = snapshotOffset();
            List<String> lastPk = state.lastPk;
            List<SourceRecord> chunk = new ArrayList<>(rows.size());
            for (List<Value> row : rows) {
                MappedRow mapped = table.mapper().map(names, oids, row);
                lastPk = table.mapper().pkTexts(names, row);
                if (mapped.id() == null) {
                    continue;
                }
                BsonDocument event = events.snapshotInsert(table.mapping().table(), mapped.id(),
                        DocumentMapper.fullDocument(mapped));
                chunk.add(record(before, event, mapped.id(), System.currentTimeMillis()));
            }
            state.lastPk = lastPk;
            state.rows += rows.size();
            state.done = rows.size() < chunkSize;
            snapJson = writeSnapshotState();
            if (!chunk.isEmpty()) {
                SourceRecord last = chunk.remove(chunk.size() - 1);
                chunk.add(new SourceRecord(last.sourcePartition(), snapshotOffset(), last.topic(), null,
                        last.keySchema(), last.key(), last.valueSchema(), last.value(), last.timestamp()));
            }
            records.addAll(chunk);
            if (state.done) {
                status(table.mapping(), "DONE", state.rows, "existing rows copied");
                log.info("{}: snapshot done, {} row(s)", entry.getKey(), state.rows);
            } else {
                mappingRepository.updateStatus(table.mapping().id(), "RUNNING", state.rows, "copying existing rows");
            }
            return;
        }
    }

    private Map<String, Object> snapshotOffset() {
        Map<String, Object> offset = new HashMap<>();
        offset.put("lsn", lastCompleteLsn);
        offset.put("snap", snapJson);
        return offset;
    }

    String writeSnapshotState() {
        BsonDocument all = new BsonDocument();
        snapshots.forEach((key, state) -> {
            BsonDocument doc = new BsonDocument("v", new BsonInt32(state.version))
                    .append("done", BsonBoolean.valueOf(state.done))
                    .append("rows", new BsonInt64(state.rows));
            if (state.lastPk != null) {
                BsonArray pk = new BsonArray();
                state.lastPk.forEach(value -> pk.add(new BsonString(value)));
                doc.append("pk", pk);
            }
            if (state.inactive) {
                doc.append("inactive", BsonBoolean.TRUE);
            }
            all.put(key, doc);
        });
        return all.toJson();
    }

    void readSnapshotState(String json) {
        snapshots.clear();
        if (json == null || json.isBlank()) {
            return;
        }
        BsonDocument all = BsonDocument.parse(json);
        for (String key : all.keySet()) {
            BsonDocument doc = all.getDocument(key);
            SnapState state = new SnapState(doc.getNumber("v").intValue());
            state.done = doc.getBoolean("done").getValue();
            state.rows = doc.getNumber("rows").longValue();
            state.inactive = doc.getBoolean("inactive", BsonBoolean.FALSE).getValue();
            if (doc.containsKey("pk")) {
                state.lastPk = new ArrayList<>();
                for (BsonValue value : doc.getArray("pk")) {
                    state.lastPk.add(value.asString().getValue());
                }
            }
            snapshots.put(key, state);
        }
        snapJson = writeSnapshotState();
    }

    // ------------------------------------------------------------------ stop

    @Override
    public void stop() {
        stopping = true;
        closeQuietly();
    }

    private void closeStream() {
        try {
            if (stream != null) {
                stream.close();
            }
        } catch (SQLException ignored) {
            // closing anyway
        }
        stream = null;
        try {
            if (replicationConnection != null) {
                replicationConnection.close();
            }
        } catch (SQLException ignored) {
            // closing anyway
        }
        replicationConnection = null;
    }

    private void closeQuietly() {
        closeStream();
        try {
            if (sql != null) {
                sql.close();
            }
        } catch (SQLException ignored) {
            // closing anyway
        }
    }

    private static long toLong(Object value) {
        return value instanceof Number number ? number.longValue() : Long.parseLong(value.toString());
    }

    @Override
    public String toString() {
        return "PgMongoSourceTask" + Arrays.asList(slotName, publication);
    }
}
