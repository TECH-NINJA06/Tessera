DROP FUNCTION IF EXISTS tessera_agent_health_due(interval);
DROP FUNCTION IF EXISTS tessera_d3_eviction_due(integer);
DROP FUNCTION IF EXISTS tessera_writeback_claim(integer, integer, uuid);
DROP TABLE IF EXISTS writebacks;
DROP TABLE IF EXISTS d3_revisions;
ALTER TABLE revisions DROP COLUMN IF EXISTS paused;
ALTER TABLE tenants DROP COLUMN IF EXISTS d3_idle_days;
ALTER TABLE connections DROP COLUMN IF EXISTS streaming_connection_id;
DELETE FROM usage_events WHERE kind IN ('streaming.bytes_evicted', 'streaming.objects_evicted', 'streaming.bytes_restored', 'writeback.bytes');
ALTER TABLE usage_events DROP CONSTRAINT usage_events_kind_check;
ALTER TABLE usage_events ADD CONSTRAINT usage_events_kind_check CHECK (kind IN (
    'encode.source_minutes', 'encode.rendition_minutes', 'storage.bytes_written', 'delivery.bytes', 'delivery.requests', 'upload.bytes'));
