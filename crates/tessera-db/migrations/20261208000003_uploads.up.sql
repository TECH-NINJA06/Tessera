-- Resumable (tus) uploads into a customer's bucket.
CREATE TABLE uploads (
    id              uuid PRIMARY KEY,
    tenant_id       uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    connection_id   uuid NOT NULL,
    -- Object path relative to the bucket root (inside the Tessera root).
    path            text NOT NULL,
    filename        text NOT NULL,
    size            bigint NOT NULL CHECK (size > 0),
    "offset"        bigint NOT NULL DEFAULT 0 CHECK ("offset" >= 0 AND "offset" <= size),
    state           text NOT NULL CHECK (state IN ('open', 'completed', 'aborted', 'expired')),
    -- Register an asset when the upload completes.
    create_asset    boolean NOT NULL DEFAULT true,
    asset_id        uuid,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    completed_at    timestamptz,
    expires_at      timestamptz NOT NULL,
    FOREIGN KEY (connection_id, tenant_id) REFERENCES connections (id, tenant_id)
);
CREATE INDEX uploads_tenant ON uploads (tenant_id, id);
ALTER TABLE uploads ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON uploads
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE, DELETE ON uploads TO tessera_app;
