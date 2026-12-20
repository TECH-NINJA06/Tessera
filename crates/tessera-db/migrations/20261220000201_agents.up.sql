-- Local agents (Tier C; Phase 3 week 27: "Local agent: tunnel, relay, auth,
-- resumable read").
--
-- * Provider `agent`: customer hardware behind NAT, reached through the agent's
--   outbound QUIC tunnel to a relay.
-- * `agents`: one row per agent connection. The enrollment token is stored only as
--   its SHA-256; the relay records presence (online, last_seen, version, roots).

ALTER TABLE connections DROP CONSTRAINT connections_provider_check;
ALTER TABLE connections ADD CONSTRAINT connections_provider_check
    CHECK (provider IN ('s3', 'r2', 'gcs', 'b2', 's3_compatible', 'fs', 'gdrive', 'agent'));

CREATE TABLE agents (
    connection_id     uuid PRIMARY KEY,
    tenant_id         uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    token_sha256      bytea NOT NULL UNIQUE CHECK (length(token_sha256) = 32),
    token_created_at  timestamptz NOT NULL DEFAULT now(),
    online            boolean NOT NULL DEFAULT false,
    -- The relay session that last reported; only it may mark the agent offline.
    session_id        uuid,
    relay             text,
    agent_version     text,
    os                text,
    roots             jsonb,
    connected_at      timestamptz,
    last_seen         timestamptz,
    FOREIGN KEY (connection_id, tenant_id) REFERENCES connections (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX agents_tenant ON agents (tenant_id, connection_id);

ALTER TABLE agents ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON agents
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE, DELETE ON agents TO tessera_app;

-- The relay authenticates an agent before its tenant is known: one narrow way past
-- RLS, from a token hash to the live connection it enrolls, and nothing else.
CREATE FUNCTION tessera_agent_authenticate(p_token_sha256 bytea)
RETURNS TABLE (tenant_id uuid, connection_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT a.tenant_id, a.connection_id
    FROM agents a
    JOIN connections c ON c.id = a.connection_id
    JOIN tenants t ON t.id = a.tenant_id
    WHERE a.token_sha256 = p_token_sha256
      AND c.deleted_at IS NULL AND c.provider = 'agent' AND t.disabled_at IS NULL
$$;
REVOKE ALL ON FUNCTION tessera_agent_authenticate(bytea) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_agent_authenticate(bytea) TO tessera_app;
