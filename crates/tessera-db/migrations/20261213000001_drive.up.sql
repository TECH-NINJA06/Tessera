-- Google Drive connections (Phase 2 week 19; spec: "Google Drive policy").
--
-- * Provider `gdrive` (Tier B): sources are picked by file id and read once into
--   worker scratch (D1); the `ingest` job row records that read.
-- * Token health: a daily job refreshes each Drive connection's token; `health`
--   holds the last result (an `invalid_grant` marks the connection unhealthy).

ALTER TABLE connections DROP CONSTRAINT connections_provider_check;
ALTER TABLE connections ADD CONSTRAINT connections_provider_check
    CHECK (provider IN ('s3', 'r2', 'gcs', 'b2', 's3_compatible', 'fs', 'gdrive'));
ALTER TABLE connections ADD COLUMN health jsonb;
ALTER TABLE connections ADD COLUMN health_checked_at timestamptz;

ALTER TABLE jobs DROP CONSTRAINT jobs_kind_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_kind_check CHECK (kind IN (
    'ingest', 'probe', 'fast_start', 'encode_chunk', 'package', 'commit', 'materialize', 'demote'));

-- Active Drive connections whose token was not checked in the last day, across
-- tenants: for the token health job.
CREATE FUNCTION tessera_token_health_due()
RETURNS TABLE (tenant_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT c.tenant_id, c.id FROM connections c
    WHERE c.provider = 'gdrive' AND c.state = 'active'
      AND (c.health_checked_at IS NULL OR c.health_checked_at < now() - interval '1 day')
    ORDER BY c.health_checked_at NULLS FIRST
    LIMIT 1000
$$;
REVOKE ALL ON FUNCTION tessera_token_health_due() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_token_health_due() TO tessera_app;
