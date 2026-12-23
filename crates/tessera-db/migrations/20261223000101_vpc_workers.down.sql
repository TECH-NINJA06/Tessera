DELETE FROM usage_events WHERE kind LIKE 'vpc.%';
ALTER TABLE usage_events DROP CONSTRAINT usage_events_kind_check;
ALTER TABLE usage_events ADD CONSTRAINT usage_events_kind_check CHECK (kind IN (
    'encode.source_minutes', 'encode.rendition_minutes', 'storage.bytes_written', 'delivery.bytes', 'delivery.requests', 'upload.bytes',
    'streaming.bytes_evicted', 'streaming.objects_evicted', 'streaming.bytes_restored', 'writeback.bytes'));
ALTER TABLE connections DROP CONSTRAINT IF EXISTS connections_customer_held;
ALTER TABLE connections DROP COLUMN IF EXISTS vpc_pool_id;
ALTER TABLE connections DROP COLUMN IF EXISTS credentials_location;
DROP FUNCTION IF EXISTS tessera_vpc_cert_lookup(bytea);
DROP TABLE IF EXISTS vpc_ca;
DROP TABLE IF EXISTS vpc_pool_certs;
DROP TABLE IF EXISTS vpc_pools;
