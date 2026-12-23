-- AI index (Phase 4): the tenant library table. The index files live in the customer's storage beside the
-- renditions; this row holds only what search and the queue need (no transcript text, no vectors).
CREATE TABLE ai_library (
    asset_id            uuid PRIMARY KEY REFERENCES assets (id) ON DELETE CASCADE,
    tenant_id           uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    title               text NOT NULL,
    duration_s          double precision NOT NULL DEFAULT 0 CHECK (duration_s >= 0),
    -- The revision to index next, and the one the ready index describes.
    wanted_revision_id  uuid NOT NULL,
    revision_id         uuid,
    state               text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'running', 'ready', 'failed')),
    -- Bumped on every write: a model change is a new version, never an overwrite.
    index_version       integer NOT NULL DEFAULT 0 CHECK (index_version >= 0),
    -- Where the files are read from: a connection of the tenant and the ai/v<N> folder in it.
    connection_id       uuid,
    index_dir           text,
    index_sha256        text,
    index_bytes         bigint NOT NULL DEFAULT 0 CHECK (index_bytes >= 0),
    segments            integer NOT NULL DEFAULT 0 CHECK (segments >= 0),
    models              jsonb NOT NULL DEFAULT '{}',
    transcript_source   text,
    -- Metering only (billing comes last): media minutes indexed, all versions.
    indexed_minutes     double precision NOT NULL DEFAULT 0,
    attempts            integer NOT NULL DEFAULT 0,
    next_attempt_at     timestamptz NOT NULL DEFAULT now(),
    lease_until         timestamptz,
    error               jsonb,
    warnings            jsonb NOT NULL DEFAULT '[]',
    indexed_at          timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ai_library_tenant ON ai_library (tenant_id, state);
CREATE INDEX ai_library_due ON ai_library (next_attempt_at) WHERE state IN ('pending', 'running');

ALTER TABLE ai_library ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON ai_library
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE, DELETE ON ai_library TO tessera_app;

-- Claim due index jobs across tenants (one asset when p_asset is set), with a lease a crashed indexer loses.
CREATE FUNCTION tessera_ai_index_claim(p_limit integer, p_lease_s integer, p_asset uuid)
RETURNS TABLE (tenant_id uuid, asset_id uuid, revision_id uuid)
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    UPDATE ai_library l
    SET state = 'running', lease_until = now() + make_interval(secs => p_lease_s), attempts = l.attempts + 1, updated_at = now()
    WHERE l.asset_id IN (
        SELECT x.asset_id FROM ai_library x
        WHERE (p_asset IS NULL OR x.asset_id = p_asset)
          AND ((x.state = 'pending' AND x.next_attempt_at <= now()) OR (x.state = 'running' AND x.lease_until < now()))
        ORDER BY x.next_attempt_at
        LIMIT p_limit
        FOR UPDATE SKIP LOCKED
    )
    RETURNING l.tenant_id, l.asset_id, l.wanted_revision_id
$$;
REVOKE ALL ON FUNCTION tessera_ai_index_claim(integer, integer, uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_ai_index_claim(integer, integer, uuid) TO tessera_app;
