-- Per-tenant feature flags (Phase 4): set by operators, readable by the tenant.
CREATE TABLE tenant_features (
    tenant_id  uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    feature    text NOT NULL CHECK (feature ~ '^[a-z][a-z0-9_]{1,40}$'),
    enabled    boolean NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, feature)
);
ALTER TABLE tenant_features ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON tenant_features
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT ON tenant_features TO tessera_app;
