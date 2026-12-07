-- Signed playback: tenants' Ed25519 signing keys (public half only) and the edge's
-- playback-id lookup.
CREATE TABLE signing_keys (
    id          text PRIMARY KEY CHECK (id ~ '^sk_[0-9a-f]{20}$'),
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    public_key  bytea NOT NULL CHECK (length(public_key) = 32),
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
CREATE INDEX signing_keys_tenant ON signing_keys (tenant_id, id);
ALTER TABLE signing_keys ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON signing_keys
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE, DELETE ON signing_keys TO tessera_app;

-- The edge resolves a playback id before it knows the tenant: one row, nothing else.
CREATE FUNCTION tessera_playback_lookup(p_id text)
RETURNS TABLE (tenant_id uuid, asset_id uuid, policy text, allowed_origins text[], disabled boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT p.tenant_id, p.asset_id, p.policy, p.allowed_origins,
           p.disabled_at IS NOT NULL OR a.deleted_at IS NOT NULL OR t.disabled_at IS NOT NULL
    FROM playback_ids p
    JOIN assets a ON a.id = p.asset_id
    JOIN tenants t ON t.id = p.tenant_id
    WHERE p.id = p_id
$$;
REVOKE ALL ON FUNCTION tessera_playback_lookup(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_playback_lookup(text) TO tessera_app;
