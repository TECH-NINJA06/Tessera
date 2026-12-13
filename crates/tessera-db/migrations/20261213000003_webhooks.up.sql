-- Webhooks (Phase 2 week 22; spec: "Signed with the Standard Webhooks scheme";
-- "At-least-once delivery, retries with exponential backoff for 72 h, then a
-- dead-letter view in the dashboard with replay").
--
-- * webhook_endpoints: where to deliver; the signing secret sealed with the
--   tenant's data key.
-- * webhook_events: the outbox. Events are written in the same transaction as the
--   state change they announce, so an event exists if and only if the change did.
-- * webhook_deliveries: one row per (event, endpoint) with its retry state; `failed`
--   rows are the dead-letter view.

CREATE TABLE webhook_endpoints (
    id           uuid PRIMARY KEY,
    tenant_id    uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    url          text NOT NULL CHECK (length(url) BETWEEN 8 AND 2048),
    secret       bytea NOT NULL,
    -- Empty: every event type.
    event_types  text[] NOT NULL DEFAULT '{}',
    state        text NOT NULL CHECK (state IN ('active', 'deleted')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    deleted_at   timestamptz,
    UNIQUE (id, tenant_id)
);
CREATE INDEX webhook_endpoints_tenant ON webhook_endpoints (tenant_id) WHERE state = 'active';

CREATE TABLE webhook_events (
    id          text PRIMARY KEY CHECK (id ~ '^msg_[A-Za-z0-9_-]{16,64}$'),
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    type        text NOT NULL,
    payload     jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX webhook_events_tenant ON webhook_events (tenant_id, created_at);

CREATE TABLE webhook_deliveries (
    event_id          text NOT NULL REFERENCES webhook_events (id) ON DELETE CASCADE,
    endpoint_id       uuid NOT NULL,
    tenant_id         uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    state             text NOT NULL CHECK (state IN ('pending', 'succeeded', 'failed')),
    attempts          integer NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    last_attempt_at   timestamptz,
    last_status       integer,
    last_error        text,
    PRIMARY KEY (event_id, endpoint_id),
    FOREIGN KEY (endpoint_id, tenant_id) REFERENCES webhook_endpoints (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX webhook_deliveries_due ON webhook_deliveries (next_attempt_at) WHERE state = 'pending';
CREATE INDEX webhook_deliveries_tenant ON webhook_deliveries (tenant_id, state);

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['webhook_endpoints', 'webhook_events', 'webhook_deliveries']
    LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (tenant_id = tessera_current_tenant()) '
            'WITH CHECK (tenant_id = tessera_current_tenant())', t);
    END LOOP;
END $$;
GRANT SELECT, INSERT, UPDATE, DELETE ON webhook_endpoints, webhook_events, webhook_deliveries TO tessera_app;

-- Deliveries due now, across tenants.
CREATE FUNCTION tessera_webhooks_due()
RETURNS TABLE (tenant_id uuid, event_id text, endpoint_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT d.tenant_id, d.event_id, d.endpoint_id FROM webhook_deliveries d
    WHERE d.state = 'pending' AND d.next_attempt_at <= now()
    ORDER BY d.next_attempt_at
    LIMIT 500
$$;
REVOKE ALL ON FUNCTION tessera_webhooks_due() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_webhooks_due() TO tessera_app;
