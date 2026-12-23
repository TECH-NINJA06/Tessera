DROP INDEX IF EXISTS clips_live_stream;
DELETE FROM clips WHERE segment_index IS NOT NULL;
ALTER TABLE clips DROP COLUMN IF EXISTS segment_index, DROP COLUMN IF EXISTS live_stream_id;
