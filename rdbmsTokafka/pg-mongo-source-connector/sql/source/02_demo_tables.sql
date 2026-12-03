-- =============================================================================
--  02_demo_tables.sql  |  SOURCE database: 2 demo tables with many column types, for testing.
--      psql -h <host> -p <port> -U <user> -d <sourcedb> -f sql\source\02_demo_tables.sql
-- =============================================================================

CREATE TABLE IF NOT EXISTS public.station (
    station_id     INTEGER        PRIMARY KEY,
    station_name   VARCHAR(100)   NOT NULL,
    city           VARCHAR(60),
    pincode        VARCHAR(10),
    capacity_kw    NUMERIC(12, 2),
    is_active      BOOLEAN        NOT NULL DEFAULT TRUE,
    opened_on      DATE,
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    tags           TEXT[],
    extra          JSONB
);

-- composite primary key + big text column (REPLICA IDENTITY FULL, see 01_source_setup.sql)
CREATE TABLE IF NOT EXISTS public.station_owner (
    station_id     INTEGER        NOT NULL,
    owner_code     VARCHAR(20)    NOT NULL,
    owner_name     VARCHAR(100)   NOT NULL,
    share_pct      NUMERIC(5, 2),
    since          TIMESTAMP,
    notes          TEXT,
    PRIMARY KEY (station_id, owner_code)
);
ALTER TABLE public.station_owner REPLICA IDENTITY FULL;

INSERT INTO public.station (station_id, station_name, city, pincode, capacity_kw, is_active, opened_on, tags, extra) VALUES
    (1, 'Ahmedabad Central', 'Ahmedabad', '380001', 150.50, TRUE,  '2024-01-15', ARRAY['fast', 'ccs2'], '{"floors": 2, "parking": true}'),
    (2, 'Surat Ring Road',   'Surat',     '395002',  60.00, TRUE,  '2024-06-01', ARRAY['slow'],          NULL),
    (3, 'Rajkot Highway',    'Rajkot',    '360001',  NULL,  FALSE, NULL,          NULL,                   '{"note": "under repair"}')
ON CONFLICT (station_id) DO NOTHING;

INSERT INTO public.station_owner (station_id, owner_code, owner_name, share_pct, since, notes) VALUES
    (1, 'OWN-01', 'Mahesh Dodia', 60.00, '2024-01-01 09:30:00', 'founder'),
    (1, 'OWN-02', 'Dhanasvi',     40.00, '2024-01-01 09:30:00', NULL)
ON CONFLICT DO NOTHING;
