-- Phase 5 live streaming: streams (stream keys stored hashed), their ingest sessions and live playback ids.
CREATE TABLE live_streams (
    id              uuid PRIMARY KEY,
    tenant_id       uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    name            text NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    connection_id   uuid NOT NULL,
    ladder          text[] NOT NULL CHECK (cardinality(ladder) BETWEEN 1 AND 5),
    latency_mode    text NOT NULL CHECK (latency_mode IN ('low', 'standard')),
    dvr_window_s    integer NOT NULL CHECK (dvr_window_s BETWEEN 30 AND 21600),
    record          boolean NOT NULL,
    key_hash        bytea NOT NULL UNIQUE CHECK (length(key_hash) = 32),
    key_hint        text NOT NULL,
    key_rotated_at  timestamptz NOT NULL DEFAULT now(),
    state           text NOT NULL DEFAULT 'idle' CHECK (state IN ('idle', 'connected', 'live', 'ended')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (id, tenant_id),
    FOREIGN KEY (connection_id, tenant_id) REFERENCES connections (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX live_streams_tenant ON live_streams (tenant_id, id);
ALTER TABLE live_streams ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON live_streams
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE, DELETE ON live_streams TO tessera_app;

-- One connection of an encoder: its media is the revision `revision_id` of the new asset `asset_id`.
CREATE TABLE live_sessions (
    id              uuid PRIMARY KEY,
    tenant_id       uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    live_stream_id  uuid NOT NULL,
    asset_id        uuid NOT NULL,
    revision_id     uuid NOT NULL,
    protocol        text NOT NULL CHECK (protocol IN ('srt', 'rtmp', 'whip')),
    worker          text NOT NULL,
    state           text NOT NULL DEFAULT 'connected' CHECK (state IN ('connected', 'live', 'ended', 'recorded', 'failed')),
    record          boolean NOT NULL,
    started_at      timestamptz NOT NULL DEFAULT now(),
    live_at         timestamptz,
    ended_at        timestamptz,
    recorded_at     timestamptz,
    duration_s      double precision,
    stats           jsonb NOT NULL DEFAULT '{}',
    error           jsonb,
    UNIQUE (id, tenant_id),
    FOREIGN KEY (live_stream_id, tenant_id) REFERENCES live_streams (id, tenant_id) ON DELETE CASCADE,
    FOREIGN KEY (asset_id, tenant_id) REFERENCES assets (id, tenant_id) ON DELETE CASCADE,
    FOREIGN KEY (revision_id, tenant_id) REFERENCES revisions (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX live_sessions_stream ON live_sessions (live_stream_id, started_at DESC);
CREATE UNIQUE INDEX live_sessions_open ON live_sessions (live_stream_id) WHERE state IN ('connected', 'live');
ALTER TABLE live_sessions ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON live_sessions
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE ON live_sessions TO tessera_app;

CREATE TABLE live_playback_ids (
    id               text PRIMARY KEY CHECK (id ~ '^[A-Za-z0-9]{16,64}$'),
    tenant_id        uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    live_stream_id   uuid NOT NULL,
    policy           text NOT NULL CHECK (policy IN ('public', 'signed')),
    allowed_origins  text[] NOT NULL DEFAULT '{}',
    created_at       timestamptz NOT NULL DEFAULT now(),
    disabled_at      timestamptz,
    FOREIGN KEY (live_stream_id, tenant_id) REFERENCES live_streams (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX live_playback_ids_stream ON live_playback_ids (live_stream_id);
ALTER TABLE live_playback_ids ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON live_playback_ids
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE ON live_playback_ids TO tessera_app;

-- Ingest workers authenticate a stream key before the tenant is known.
CREATE FUNCTION tessera_live_key_lookup(p_hash bytea)
RETURNS TABLE (tenant_id uuid, live_stream_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT s.tenant_id, s.id FROM live_streams s JOIN tenants t ON t.id = s.tenant_id
    WHERE s.key_hash = p_hash AND t.disabled_at IS NULL
$$;
REVOKE ALL ON FUNCTION tessera_live_key_lookup(bytea) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_live_key_lookup(bytea) TO tessera_app;

CREATE FUNCTION tessera_live_playback_lookup(p_id text)
RETURNS TABLE (tenant_id uuid, live_stream_id uuid, policy text, allowed_origins text[], disabled boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT p.tenant_id, p.live_stream_id, p.policy, p.allowed_origins,
           p.disabled_at IS NOT NULL OR t.disabled_at IS NOT NULL
    FROM live_playback_ids p JOIN tenants t ON t.id = p.tenant_id
    WHERE p.id = p_id
$$;
REVOKE ALL ON FUNCTION tessera_live_playback_lookup(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_live_playback_lookup(text) TO tessera_app;

-- A worker's sessions left open when it stopped (it restarts with the same node id).
CREATE FUNCTION tessera_live_sessions_of(p_worker text)
RETURNS TABLE (tenant_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT s.tenant_id, s.id FROM live_sessions s WHERE s.worker = p_worker AND s.state IN ('connected', 'live')
$$;
REVOKE ALL ON FUNCTION tessera_live_sessions_of(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_live_sessions_of(text) TO tessera_app;

-- A live session's revision is built by its ingest worker, not the job graph: keep it out of job recovery.
CREATE OR REPLACE FUNCTION tessera_revisions_in_flight()
RETURNS TABLE (tenant_id uuid, asset_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT r.tenant_id, r.asset_id, r.id FROM revisions r
    JOIN assets a ON a.id = r.asset_id AND a.deleted_at IS NULL
    WHERE r.state IN ('pending', 'probing', 'fast_start_ready', 'encoding')
      AND NOT EXISTS (SELECT 1 FROM live_sessions s WHERE s.revision_id = r.id)
    ORDER BY r.id
$$;
