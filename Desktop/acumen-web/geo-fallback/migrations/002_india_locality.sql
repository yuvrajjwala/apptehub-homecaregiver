-- 002_india_locality.sql
--
-- The India village/locality cache keys cells at ~1.1 km (precision 2), which
-- the original CHECK (precision BETWEEN 3 AND 6) did not allow. Widen it.
-- Idempotent; touches only the constraint, no data.

BEGIN;

ALTER TABLE geocode_cache DROP CONSTRAINT IF EXISTS geocode_cache_precision_check;
ALTER TABLE geocode_cache ADD CONSTRAINT geocode_cache_precision_check CHECK (precision BETWEEN 1 AND 6);

INSERT INTO schema_migrations (version) VALUES ('002_india_locality')
ON CONFLICT (version) DO NOTHING;

COMMIT;
