-- =============================================================================
--  02_demo_mapping.sql  |  META database: mapping rows for the 2 demo tables (sql\source\02_demo_tables.sql)
--      & "C:\Program Files\PostgreSQL\18\bin\psql.exe" -h localhost -p 5433 -U postgres -d silver -f sql\meta\02_demo_mapping.sql
--
--  Before the first event arrives, create the bronze collections (the subscriber never creates them):
--      mongosh "mongodb://localhost:27017/?replicaSet=rs0" --eval "db.getSiblingDB('bronze_db').createCollection('sql_station'); db.getSiblingDB('bronze_db').createCollection('sql_station_owner')"
-- =============================================================================

INSERT INTO meta.rdbms_table_mapping (source_schema, source_table, mongo_collection, snapshot_mode) VALUES
    ('public', 'station',       'sql_station',       'INITIAL'),
    ('public', 'station_owner', 'sql_station_owner', 'INITIAL')
ON CONFLICT (source_schema, source_table) DO UPDATE
    SET mongo_collection = EXCLUDED.mongo_collection, active = TRUE, updated_at = now();

-- column mapping examples (columns without a row get the default rule: station_name -> stationName)
INSERT INTO meta.rdbms_column_mapping (table_mapping_id, source_column, mongo_key, target_type, include)
SELECT t.id, c.source_column, c.mongo_key, c.target_type, c.include
  FROM meta.rdbms_table_mapping t
  JOIN (VALUES
        ('station', 'station_name', 'name',             'AUTO',   TRUE),   -- other key
        ('station', 'city',         'address.city',     'AUTO',   TRUE),   -- nested: { address: { city, pincode } }
        ('station', 'pincode',      'address.pincode',  'AUTO',   TRUE),
        ('station', 'capacity_kw',  'capacityKw',       'DOUBLE', TRUE),   -- numeric -> double instead of Decimal128
        ('station_owner', 'notes',  NULL,               'AUTO',   FALSE)   -- not sent
       ) AS c (source_table, source_column, mongo_key, target_type, include)
    ON c.source_table = t.source_table
ON CONFLICT (table_mapping_id, source_column) DO UPDATE
    SET mongo_key = EXCLUDED.mongo_key, target_type = EXCLUDED.target_type, include = EXCLUDED.include, updated_at = now();

-- the subscriber's mapping is filled by the trigger:
SELECT source, destination, db_type, active FROM meta.cdc_collection_mapping WHERE db_type = 'SQL' ORDER BY source;

-- ---------------------------------------------------------------- examples (by hand)
-- copy a table again:         UPDATE meta.rdbms_table_mapping SET snapshot_version = snapshot_version + 1 WHERE source_table = 'station';
-- stop a table:               UPDATE meta.rdbms_table_mapping SET active = FALSE WHERE source_table = 'station';
--                             (active again later -> its rows are copied again automatically)
-- only new changes, no copy:  INSERT ... snapshot_mode = 'NEVER'
