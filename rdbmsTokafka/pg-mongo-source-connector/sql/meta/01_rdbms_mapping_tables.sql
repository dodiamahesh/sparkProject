-- =============================================================================
--  01_rdbms_mapping_tables.sql  |  META database (same DB as the subscriber's meta tables, e.g. silver @ 5433)
--
--  Run (once; running it again is safe):
--      & "C:\Program Files\PostgreSQL\18\bin\psql.exe" -h localhost -p 5433 -U postgres -d silver -f sql\meta\01_rdbms_mapping_tables.sql
--
--  meta.rdbms_table_mapping   which RDBMS tables the connector captures, and to which bronze collection they go
--  meta.rdbms_column_mapping  (optional) RDBMS column -> mongo key / forced type / include
--
--  A trigger keeps meta.cdc_collection_mapping (the table the SUBSCRIBER reads) in sync:
--      rdbms_table_mapping (source_table, mongo_collection, active)  ->  cdc_collection_mapping (source, destination, 'SQL', active)
--  so you edit only ONE table.
--
--  Event format on Kafka: ns.coll = source_table, "dbType": "RDBMS". The subscriber looks up (ns.coll, 'SQL').
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS meta;

-- the subscriber's table (same definition as mongoKafkaConnectorDemo\sample-data\00_cdc_collection_mapping.sql)
CREATE TABLE IF NOT EXISTS meta.cdc_collection_mapping (
    source       VARCHAR(255) NOT NULL,
    destination  VARCHAR(255) NOT NULL,
    db_type      VARCHAR(10)  NOT NULL CHECK (db_type IN ('NOSQL', 'SQL')),
    active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (source, db_type)
);

-- ---------------------------------------------------------------- table mapping
CREATE TABLE IF NOT EXISTS meta.rdbms_table_mapping (
    id                      BIGSERIAL    PRIMARY KEY,
    source_schema           VARCHAR(128) NOT NULL DEFAULT 'public',
    source_table            VARCHAR(128) NOT NULL,              -- = ns.coll in the Kafka event
    mongo_collection        VARCHAR(255) NOT NULL,              -- destination collection in bronze_db
    snapshot_mode           VARCHAR(10)  NOT NULL DEFAULT 'INITIAL'
                            CHECK (snapshot_mode IN ('INITIAL', 'NEVER')),   -- INITIAL = copy existing rows once
    snapshot_version        INT          NOT NULL DEFAULT 1,    -- +1 = copy the existing rows again
    unmapped_column_policy  VARCHAR(10)  NOT NULL DEFAULT 'AUTO'
                            CHECK (unmapped_column_policy IN ('AUTO', 'IGNORE')),  -- column without column-mapping row
    active                  BOOLEAN      NOT NULL DEFAULT TRUE,
    -- written by the connector (only for information; the real progress is in the Kafka Connect offsets)
    snapshot_status         VARCHAR(10)  NOT NULL DEFAULT 'PENDING',  -- PENDING / RUNNING / DONE / SKIPPED / FAILED
    snapshot_rows           BIGINT       NOT NULL DEFAULT 0,
    snapshot_started_at     TIMESTAMPTZ,
    snapshot_finished_at    TIMESTAMPTZ,
    status_message          TEXT,
    created_at              TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (source_schema, source_table),
    UNIQUE (source_table)          -- ns.coll is only the table name, so a name may be mapped once
);

COMMENT ON TABLE meta.rdbms_table_mapping IS
    'pg-mongo-source-connector: RDBMS table -> bronze collection. Only active rows are captured.';

-- ---------------------------------------------------------------- column mapping
CREATE TABLE IF NOT EXISTS meta.rdbms_column_mapping (
    table_mapping_id  BIGINT       NOT NULL REFERENCES meta.rdbms_table_mapping (id) ON DELETE CASCADE,
    source_column     VARCHAR(128) NOT NULL,
    mongo_key         VARCHAR(255),                 -- NULL = default rule (station_name -> stationName); "a.b" = nested
    target_type       VARCHAR(10)  NOT NULL DEFAULT 'AUTO'
                      CHECK (target_type IN ('AUTO', 'STRING', 'INT', 'LONG', 'DOUBLE', 'DECIMAL', 'DATE', 'BOOL', 'JSON', 'OBJECTID')),
    include           BOOLEAN      NOT NULL DEFAULT TRUE,   -- false = column is not sent
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (table_mapping_id, source_column),
    CHECK (mongo_key IS NULL OR (mongo_key NOT LIKE '$%' AND mongo_key NOT LIKE '%.$%'
                                 AND mongo_key NOT LIKE '%..%' AND mongo_key NOT LIKE '.%' AND mongo_key NOT LIKE '%.'
                                 AND mongo_key <> '_id' AND mongo_key NOT LIKE '\_id.%'))
);

-- ---------------------------------------------------------------- sync trigger -> subscriber mapping
CREATE OR REPLACE FUNCTION meta.sync_rdbms_to_cdc_mapping() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        UPDATE meta.cdc_collection_mapping SET active = FALSE, updated_at = now()
         WHERE source = OLD.source_table AND db_type = 'SQL';
        RETURN OLD;
    END IF;
    IF TG_OP = 'UPDATE' AND OLD.source_table <> NEW.source_table THEN
        UPDATE meta.cdc_collection_mapping SET active = FALSE, updated_at = now()
         WHERE source = OLD.source_table AND db_type = 'SQL';
    END IF;
    INSERT INTO meta.cdc_collection_mapping (source, destination, db_type, active)
    VALUES (NEW.source_table, NEW.mongo_collection, 'SQL', NEW.active)
    ON CONFLICT (source, db_type) DO UPDATE
        SET destination = EXCLUDED.destination, active = EXCLUDED.active, updated_at = now();
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS trg_sync_rdbms_to_cdc_mapping ON meta.rdbms_table_mapping;
CREATE TRIGGER trg_sync_rdbms_to_cdc_mapping
    AFTER INSERT OR DELETE OR UPDATE OF source_table, mongo_collection, active ON meta.rdbms_table_mapping
    FOR EACH ROW EXECUTE FUNCTION meta.sync_rdbms_to_cdc_mapping();

SELECT id, source_schema, source_table, mongo_collection, snapshot_mode, active, snapshot_status, snapshot_rows
  FROM meta.rdbms_table_mapping ORDER BY id;
