DROP FUNCTION IF EXISTS tessera_purge_due();
DROP TABLE IF EXISTS usage_events;
ALTER TABLE revisions DROP COLUMN IF EXISTS purged_at;
ALTER TABLE tenants DROP COLUMN IF EXISTS superseded_grace_days;
