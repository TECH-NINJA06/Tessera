-- Multi-CDN delivery (Phase 3 week 31: "Common Access Token; second CDN; content
-- steering failover").
--
-- * `cdns`: a tenant's CDNs in front of the playback edge. Each one is a content
--   steering pathway (`name` is its PATHWAY-ID / serviceLocation). Lower `priority`
--   is preferred; `weight` splits sessions between CDNs of equal priority;
--   `enabled = false` is the manual switch that takes a CDN out of steering.
-- * `cdn_keys`: per-CDN token keys (CAT or HMAC), sealed with the tenant's data key.
--   The newest key signs; older ones keep verifying until `retire_at` (rotation).

CREATE TABLE cdns (
    id          uuid PRIMARY KEY,
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    name        text NOT NULL CHECK (name ~ '^[a-z0-9][a-z0-9._-]{0,31}$'),
    base_url    text NOT NULL,
    token_type  text NOT NULL CHECK (token_type IN ('cat', 'hmac')),
    priority    integer NOT NULL DEFAULT 1 CHECK (priority BETWEEN 0 AND 100),
    weight      integer NOT NULL DEFAULT 100 CHECK (weight BETWEEN 0 AND 1000),
    enabled     boolean NOT NULL DEFAULT true,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (id, tenant_id),
    UNIQUE (tenant_id, name)
);

CREATE TABLE cdn_keys (
    kid         text PRIMARY KEY,
    cdn_id      uuid NOT NULL,
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    sealed_key  bytea NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    retire_at   timestamptz,
    FOREIGN KEY (cdn_id, tenant_id) REFERENCES cdns (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX cdn_keys_cdn ON cdn_keys (tenant_id, cdn_id, created_at);

ALTER TABLE cdns ENABLE ROW LEVEL SECURITY;
ALTER TABLE cdn_keys ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON cdns
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
CREATE POLICY tenant_isolation ON cdn_keys
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE, DELETE ON cdns, cdn_keys TO tessera_app;

-- The health prober runs for every tenant: one narrow way past RLS, to the probe
-- targets of enabled CDNs and nothing else (no keys).
CREATE FUNCTION tessera_cdn_probe_targets()
RETURNS TABLE (id uuid, tenant_id uuid, base_url text)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT c.id, c.tenant_id, c.base_url
    FROM cdns c JOIN tenants t ON t.id = c.tenant_id
    WHERE c.enabled AND t.disabled_at IS NULL
$$;
REVOKE ALL ON FUNCTION tessera_cdn_probe_targets() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_cdn_probe_targets() TO tessera_app;
