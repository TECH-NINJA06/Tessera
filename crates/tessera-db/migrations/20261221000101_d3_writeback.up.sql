-- Agent write-back, offline handling and the streaming copy (Phase 3 week 28; spec:
-- "write-back of outputs; offline handling backed by D3"; "D3 complete").
--
-- D3, the store Tier B/C renditions stream from, is the customer's own bucket:
-- Tessera hosts no media (so no quota and no storage price).
--
-- * `connections.streaming_connection_id`: a drive's or agent's streaming bucket, a
--   Tier A connection of the same tenant.
-- * `d3_revisions`: what each revision holds in that bucket (bytes, objects), when it
--   was last played, and whether it was evicted.
-- * `tenants.d3_idle_days`: evict copies idle this long; NULL (default): never.
-- * `revisions.paused`: set while a job waits for its source (agent offline), so
--   the API shows a paused ingest rather than a stuck one; cleared when it resumes.
-- * `writebacks`: the queue copying a Tier C revision's outputs from the streaming
--   bucket back to the customer's folder through the agent; retried while it is offline.

ALTER TABLE connections ADD COLUMN streaming_connection_id uuid REFERENCES connections (id)
    CHECK (streaming_connection_id <> id);
CREATE INDEX connections_streaming ON connections (streaming_connection_id) WHERE streaming_connection_id IS NOT NULL;

ALTER TABLE tenants ADD COLUMN d3_idle_days integer CHECK (d3_idle_days BETWEEN 1 AND 3650);

ALTER TABLE revisions ADD COLUMN paused jsonb;

ALTER TABLE usage_events DROP CONSTRAINT usage_events_kind_check;
ALTER TABLE usage_events ADD CONSTRAINT usage_events_kind_check CHECK (kind IN (
    'encode.source_minutes', 'encode.rendition_minutes', 'storage.bytes_written', 'delivery.bytes', 'delivery.requests', 'upload.bytes',
    'streaming.bytes_evicted', 'streaming.objects_evicted', 'streaming.bytes_restored', 'writeback.bytes'));

CREATE TABLE d3_revisions (
    revision_id         uuid PRIMARY KEY REFERENCES revisions (id) ON DELETE CASCADE,
    tenant_id           uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    asset_id            uuid NOT NULL,
    bytes               bigint NOT NULL DEFAULT 0 CHECK (bytes >= 0),
    objects             integer NOT NULL DEFAULT 0 CHECK (objects >= 0),
    committed_at        timestamptz NOT NULL DEFAULT now(),
    last_access_at      timestamptz NOT NULL DEFAULT now(),
    evicted_at          timestamptz,
    -- An evicted copy's objects are gone from D3 (false: the janitor deletes them).
    purged              boolean NOT NULL DEFAULT false,
    evictions           integer NOT NULL DEFAULT 0,
    rematerializations  integer NOT NULL DEFAULT 0
);
CREATE INDEX d3_revisions_tenant ON d3_revisions (tenant_id, asset_id);
CREATE INDEX d3_revisions_idle ON d3_revisions (last_access_at) WHERE evicted_at IS NULL;

CREATE TABLE writebacks (
    revision_id      uuid PRIMARY KEY REFERENCES revisions (id) ON DELETE CASCADE,
    tenant_id        uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    asset_id         uuid NOT NULL,
    connection_id    uuid NOT NULL,
    -- Latest commit generation to copy, and the last one copied.
    generation       bigint NOT NULL,
    done_generation  bigint,
    state            text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'running', 'done', 'failed')),
    attempts         integer NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    lease_until      timestamptz,
    files            integer NOT NULL DEFAULT 0,
    files_skipped    integer NOT NULL DEFAULT 0,
    bytes            bigint NOT NULL DEFAULT 0,
    last_error       jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    completed_at     timestamptz
);
CREATE INDEX writebacks_due ON writebacks (next_attempt_at) WHERE state IN ('pending', 'running');
CREATE INDEX writebacks_connection ON writebacks (tenant_id, connection_id, state);

ALTER TABLE d3_revisions ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON d3_revisions
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
ALTER TABLE writebacks ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON writebacks
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE, DELETE ON d3_revisions, writebacks TO tessera_app;

-- Claim due write-backs across tenants (one revision when p_revision is set), with a
-- lease so a crashed runner's claim is taken over.
CREATE FUNCTION tessera_writeback_claim(p_limit integer, p_lease_s integer, p_revision uuid)
RETURNS TABLE (tenant_id uuid, revision_id uuid, asset_id uuid, connection_id uuid, generation bigint)
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    UPDATE writebacks w
    SET state = 'running', lease_until = now() + make_interval(secs => p_lease_s), attempts = w.attempts + 1, updated_at = now()
    WHERE w.revision_id IN (
        SELECT x.revision_id FROM writebacks x
        WHERE (p_revision IS NULL OR x.revision_id = p_revision)
          AND ((x.state = 'pending' AND x.next_attempt_at <= now()) OR (x.state = 'running' AND x.lease_until < now()))
        ORDER BY x.next_attempt_at
        LIMIT p_limit
        FOR UPDATE SKIP LOCKED
    )
    RETURNING w.tenant_id, w.revision_id, w.asset_id, w.connection_id, w.generation
$$;

-- Committed D3 copies idle longer than their tenant's period that can be rebuilt
-- from the customer's copy: Tier B (the drive archive is written at commit) or
-- Tier C whose write-back of the current generation is confirmed, on a connection
-- that is active and healthy. Also evicted copies whose objects are still there.
CREATE FUNCTION tessera_d3_eviction_due(p_limit integer)
RETURNS TABLE (tenant_id uuid, asset_id uuid, revision_id uuid, bytes bigint, objects integer)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT d.tenant_id, d.asset_id, d.revision_id, d.bytes, d.objects
    FROM d3_revisions d
    JOIN tenants t ON t.id = d.tenant_id
    JOIN revisions r ON r.id = d.revision_id
    JOIN assets a ON a.id = d.asset_id
    JOIN connections c ON c.id = a.connection_id
    LEFT JOIN writebacks w ON w.revision_id = d.revision_id
    WHERE (d.evicted_at IS NOT NULL AND NOT d.purged)
       OR (d.evicted_at IS NULL
      AND d.last_access_at < now() - make_interval(days => t.d3_idle_days)
      AND r.state = 'committed' AND a.deleted_at IS NULL
      AND c.state = 'active' AND c.health->>'ok' IS DISTINCT FROM 'false'
      AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.revision_id = d.revision_id AND j.state = 'running')
      AND (c.tier = 'B' OR (c.provider = 'agent' AND w.state = 'done' AND w.done_generation >= r.commit_generation)))
    ORDER BY d.last_access_at
    LIMIT p_limit
$$;

-- Agent connections whose health must change: offline longer than p_after and not
-- yet flagged, or back online while flagged.
CREATE FUNCTION tessera_agent_health_due(p_after interval)
RETURNS TABLE (tenant_id uuid, connection_id uuid, online boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT a.tenant_id, a.connection_id, (a.online AND a.last_seen > now() - interval '1 minute')
    FROM agents a JOIN connections c ON c.id = a.connection_id
    WHERE c.state = 'active' AND a.last_seen IS NOT NULL
      AND (
        ((NOT a.online OR a.last_seen < now() - interval '1 minute') AND a.last_seen < now() - p_after
            AND c.health->>'code' IS DISTINCT FROM 'agent.offline')
        OR (a.online AND a.last_seen > now() - interval '1 minute' AND c.health->>'code' = 'agent.offline')
      )
$$;

REVOKE ALL ON FUNCTION tessera_writeback_claim(integer, integer, uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_d3_eviction_due(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_agent_health_due(interval) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_writeback_claim(integer, integer, uuid) TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_d3_eviction_due(integer) TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_agent_health_due(interval) TO tessera_app;
