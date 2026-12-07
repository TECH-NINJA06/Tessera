-- Usage metering and retention of superseded revisions.

-- Spec: "Superseded revisions are deleted after a customer-set grace period
-- (default 7 days) only from folders Tessera created."
ALTER TABLE tenants ADD COLUMN superseded_grace_days integer NOT NULL DEFAULT 7
    CHECK (superseded_grace_days BETWEEN 0 AND 365);
ALTER TABLE revisions ADD COLUMN purged_at timestamptz;

CREATE TABLE usage_events (
    id           bigserial PRIMARY KEY,
    tenant_id    uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    occurred_at  timestamptz NOT NULL DEFAULT now(),
    kind         text NOT NULL CHECK (kind IN (
                     'encode.source_minutes', 'encode.rendition_minutes',
                     'storage.bytes_written', 'delivery.bytes', 'delivery.requests',
                     'upload.bytes')),
    quantity     double precision NOT NULL CHECK (quantity >= 0),
    -- No foreign keys: usage outlives deleted assets.
    asset_id     uuid,
    revision_id  uuid,
    detail       jsonb
);
CREATE INDEX usage_events_tenant_time ON usage_events (tenant_id, occurred_at);
ALTER TABLE usage_events ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON usage_events
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
-- Append-only for the app.
GRANT SELECT, INSERT ON usage_events TO tessera_app;
GRANT USAGE ON SEQUENCE usage_events_id_seq TO tessera_app;

-- Superseded revisions past their tenant's grace period, across tenants.
CREATE FUNCTION tessera_purge_due()
RETURNS TABLE (tenant_id uuid, asset_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT r.tenant_id, r.asset_id, r.id
    FROM revisions r JOIN tenants t ON t.id = r.tenant_id
    WHERE r.state = 'superseded' AND r.purged_at IS NULL
      AND r.updated_at < now() - make_interval(days => t.superseded_grace_days)
    ORDER BY r.updated_at
    LIMIT 1000
$$;
REVOKE ALL ON FUNCTION tessera_purge_due() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_purge_due() TO tessera_app;
