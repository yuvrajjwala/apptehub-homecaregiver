-- 001_geocoding.sql
--
-- Additive and idempotent: only CREATE ... IF NOT EXISTS / ON CONFLICT DO
-- NOTHING. Safe to re-run. Touches nothing outside the dedicated `geocoding`
-- database. Rollback: see ROLLBACK.md (turn the flags off; the tables can be
-- left in place, or the whole database dropped since nothing else uses it).

BEGIN;

CREATE TABLE IF NOT EXISTS schema_migrations (
    version    text        PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

-- One row per (normalised cell, provider). Cell keys are integers -
-- round(lat * 10^precision) - so lookups never compare floats.
--
-- Google-derived content (formatted_address, components, result_*,
-- location_type, result_types) is only kept until expires_at, then scrubbed
-- to status='expired'. place_id is exempt from Google's caching restriction
-- and is kept. See README.md "Google Maps Platform terms".
CREATE TABLE IF NOT EXISTS geocode_cache (
    id                bigserial        PRIMARY KEY,
    precision         smallint         NOT NULL CHECK (precision BETWEEN 3 AND 6),
    lat_key           integer          NOT NULL,
    lon_key           integer          NOT NULL,
    provider          text             NOT NULL,
    status            text             NOT NULL CHECK (status IN ('ok', 'zero_results', 'expired')),
    formatted_address text,
    components        jsonb,
    place_id          text,
    location_type     text,
    result_types      text[],
    result_lat        double precision,
    result_lon        double precision,
    quality           smallint         NOT NULL DEFAULT 0,
    fetched_at        timestamptz      NOT NULL DEFAULT now(),
    expires_at        timestamptz      NOT NULL,
    scrubbed_at       timestamptz,
    hit_count         bigint           NOT NULL DEFAULT 0,
    last_hit_at       timestamptz,
    CONSTRAINT geocode_cache_cell_uq UNIQUE (precision, lat_key, lon_key, provider),
    -- An 'ok' row can never be stored without a real address.
    CONSTRAINT geocode_cache_ok_has_address
        CHECK (status <> 'ok' OR (formatted_address IS NOT NULL AND length(btrim(formatted_address)) > 0))
);

CREATE INDEX IF NOT EXISTS geocode_cache_expires_idx
    ON geocode_cache (expires_at) WHERE status <> 'expired';

-- The Google usage counter. One row per provider; every outbound attempt
-- reserves a unit with a single conditional UPDATE (see geofallback.py
-- DbStore.reserve_google). disabled_at / alert_sent_at make "limit reached"
-- durable across restarts and make the alert fire exactly once.
CREATE TABLE IF NOT EXISTS geocode_quota (
    provider        text        PRIMARY KEY,
    used            bigint      NOT NULL DEFAULT 0 CHECK (used >= 0),
    hard_limit      bigint      NOT NULL,
    day             date        NOT NULL DEFAULT current_date,
    day_used        bigint      NOT NULL DEFAULT 0 CHECK (day_used >= 0),
    disabled_at     timestamptz,
    disabled_reason text,
    alert_sent_at   timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

INSERT INTO geocode_quota (provider, hard_limit)
VALUES ('google', 1000000)
ON CONFLICT (provider) DO NOTHING;

-- Audit trail for limit events, manual enable/disable, config errors.
CREATE TABLE IF NOT EXISTS geocode_events (
    id      bigserial   PRIMARY KEY,
    at      timestamptz NOT NULL DEFAULT now(),
    level   text        NOT NULL,
    kind    text        NOT NULL,
    message text        NOT NULL,
    details jsonb
);

CREATE INDEX IF NOT EXISTS geocode_events_at_idx ON geocode_events (at DESC);

INSERT INTO schema_migrations (version) VALUES ('001_geocoding')
ON CONFLICT (version) DO NOTHING;

COMMIT;
