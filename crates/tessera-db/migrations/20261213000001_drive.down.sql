DROP FUNCTION IF EXISTS tessera_token_health_due();
DELETE FROM jobs WHERE kind = 'ingest';
ALTER TABLE jobs DROP CONSTRAINT jobs_kind_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_kind_check CHECK (kind IN (
    'probe', 'fast_start', 'encode_chunk', 'package', 'commit', 'materialize', 'demote'));
ALTER TABLE connections DROP COLUMN IF EXISTS health_checked_at;
ALTER TABLE connections DROP COLUMN IF EXISTS health;
DELETE FROM connections WHERE provider = 'gdrive';
ALTER TABLE connections DROP CONSTRAINT connections_provider_check;
ALTER TABLE connections ADD CONSTRAINT connections_provider_check
    CHECK (provider IN ('s3', 'r2', 'gcs', 'b2', 's3_compatible', 'fs'));
