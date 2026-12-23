-- Phase 5 DRM: an asset's content key, sealed with the tenant's data key. Keys never go to the customer's bucket.
CREATE TABLE drm_keys (
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    asset_id    uuid NOT NULL,
    kid         uuid NOT NULL,
    sealed_key  bytea NOT NULL,
    iv          bytea NOT NULL CHECK (length(iv) = 16),
    provider    text NOT NULL CHECK (provider IN ('local', 'cpix')),
    systems     text[] NOT NULL CHECK (cardinality(systems) >= 1),
    -- Per-system signalling (pssh, key URIs): public data, also in the bucket's manifests.
    signals     jsonb NOT NULL DEFAULT '[]',
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, asset_id),
    UNIQUE (tenant_id, kid),
    FOREIGN KEY (asset_id, tenant_id) REFERENCES assets (id, tenant_id) ON DELETE CASCADE
);
ALTER TABLE drm_keys ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON drm_keys
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE ON drm_keys TO tessera_app;
