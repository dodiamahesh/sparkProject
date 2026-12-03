-- =============================================================================
--  01_source_setup.sql  |  SOURCE database (PostgreSQL 13+ / EDB EPAS 13+). Run as superuser / DBA.
--
--      psql -h <host> -p <port> -U <superuser> -d <sourcedb> -f sql\source\01_source_setup.sql
--      (EPAS default: port 5444, superuser enterprisedb)
--
--  STEP 0 (server, needs a RESTART): in postgresql.conf
--      wal_level = logical
--      max_replication_slots = 10          (>= 1 per connector)
--      max_wal_senders = 10
--      max_slot_wal_keep_size = 50GB       (PG/EPAS 13+: a stopped connector cannot fill the disk; size it!)
--  pg_hba.conf: a logical replication connection matches the normal DATABASE entry (not the "replication"
--  keyword), so one line is enough:   host  <sourcedb>  pgcdc  <connect-worker-ip>/32  scram-sha-256
-- =============================================================================

SHOW wal_level;                -- must be 'logical'
SHOW max_replication_slots;
SELECT version();

-- ---------------------------------------------------------------- connector user
-- REPLICATION = may create/read a replication slot. Change the password!
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgcdc') THEN
        CREATE ROLE pgcdc WITH LOGIN REPLICATION PASSWORD 'change_me';
    END IF;
END $$;

SELECT format('GRANT CONNECT ON DATABASE %I TO pgcdc', current_database()) \gexec
GRANT USAGE ON SCHEMA public TO pgcdc;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO pgcdc;               -- snapshot reads
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO pgcdc;

-- ---------------------------------------------------------------- publication
-- Option A (publication.manage=true, default): the connector creates the publication and adds every mapped
--          table itself. Then pgcdc must OWN the publication and the tables (or be superuser) -> often not OK in prod.
-- Option B (publication.manage=false, recommended for production): the DBA creates it and adds the tables:
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'mongo_fmt_pub') THEN
        CREATE PUBLICATION mongo_fmt_pub;                           -- empty; add tables one by one
    END IF;
END $$;
-- per table (when you onboard it, BEFORE / together with its rdbms_table_mapping row):
--   ALTER PUBLICATION mongo_fmt_pub ADD TABLE public.station;
-- partitioned tables (PG/EPAS 13+): events under the parent name
--   ALTER PUBLICATION mongo_fmt_pub SET (publish_via_partition_root = true);

-- ---------------------------------------------------------------- replica identity
-- DEFAULT (primary key) is enough for insert/update/delete.
-- FULL only for tables with big text/bytea/jsonb columns (TOAST): then an update always carries the whole row.
-- FULL writes more WAL, so do not set it everywhere.
--   ALTER TABLE public.station_owner REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------- HA / failover (production)
-- A logical slot lives on the primary only. After a failover it is gone (connector stops: slot.missing.policy=FAIL).
--   PG/EPAS 17: create the slot with failover=true and set sync_replication_slots=on on the standby:
--     SELECT pg_create_logical_replication_slot('mongo_fmt_slot', 'pgoutput', false, false, true);
--   older EPAS: EDB pg_failover_slots extension.

-- ---------------------------------------------------------------- monitoring (run any time)
SELECT slot_name, plugin, active, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag
  FROM pg_replication_slots;
SELECT * FROM pg_publication_tables WHERE pubname = 'mongo_fmt_pub';
