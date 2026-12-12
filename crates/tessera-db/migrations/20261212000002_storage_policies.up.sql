-- Lazy and archive storage policies (Phase 2 week 18; spec: "Storage policies").
--
-- * Demand counters: viewer sessions and rung requests on revisions that still have
--   rungs to build. The edge records them; reaching a threshold claims a
--   materialization job.
-- * Rung activity: when each on-demand rung was built and last played, for idle-rung
--   demotion; demoted rungs' objects are deleted a day later.
-- * Jobs: two new kinds. At most one generation-changing job (materialize or demote)
--   is queued or running per revision, so tessera.json generations never race.

ALTER TABLE jobs DROP CONSTRAINT jobs_kind_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_kind_check CHECK (kind IN (
    'probe', 'fast_start', 'encode_chunk', 'package', 'commit', 'materialize', 'demote'));
CREATE UNIQUE INDEX jobs_one_rung_job ON jobs (revision_id)
    WHERE kind IN ('materialize', 'demote') AND state IN ('queued', 'running');

-- Customer-set idle period after which on-demand rungs are demoted (NULL: never).
ALTER TABLE assets ADD COLUMN demote_after_days integer
    CHECK (demote_after_days BETWEEN 1 AND 3650);

CREATE TABLE demand_events (
    id           bigserial PRIMARY KEY,
    tenant_id    uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    revision_id  uuid NOT NULL,
    kind         text NOT NULL CHECK (kind IN ('session', 'rung_request')),
    rung         text,
    at           timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (revision_id, tenant_id) REFERENCES revisions (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX demand_events_revision ON demand_events (revision_id, at);
CREATE INDEX demand_events_age ON demand_events (at);

CREATE TABLE rung_activity (
    tenant_id           uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    revision_id         uuid NOT NULL,
    rung                text NOT NULL,
    materialized_at     timestamptz NOT NULL DEFAULT now(),
    last_played_at      timestamptz,
    demoted_at          timestamptz,
    objects_deleted_at  timestamptz,
    PRIMARY KEY (revision_id, rung),
    FOREIGN KEY (revision_id, tenant_id) REFERENCES revisions (id, tenant_id) ON DELETE CASCADE
);

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['demand_events', 'rung_activity']
    LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (tenant_id = tessera_current_tenant()) '
            'WITH CHECK (tenant_id = tessera_current_tenant())', t);
    END LOOP;
END $$;
GRANT SELECT, INSERT, UPDATE, DELETE ON demand_events, rung_activity TO tessera_app;
GRANT USAGE ON SEQUENCE demand_events_id_seq TO tessera_app;

-- On-demand rungs idle past their asset's demotion period, across tenants. Only the
-- current, committed revision of a live asset; anchors never appear here because
-- only materialized rungs get a rung_activity row.
CREATE FUNCTION tessera_demotion_due()
RETURNS TABLE (tenant_id uuid, asset_id uuid, revision_id uuid, rung text)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT r.tenant_id, r.asset_id, r.id, ra.rung
    FROM rung_activity ra
    JOIN revisions r ON r.id = ra.revision_id AND r.tenant_id = ra.tenant_id
    JOIN assets a ON a.id = r.asset_id AND a.tenant_id = r.tenant_id
    WHERE a.deleted_at IS NULL AND a.current_revision_id = r.id
      AND a.demote_after_days IS NOT NULL AND a.storage_policy <> 'eager'
      AND r.state = 'committed'
      AND ra.demoted_at IS NULL AND ra.rung = ANY (r.rungs_materialized)
      AND coalesce(ra.last_played_at, ra.materialized_at)
          < now() - make_interval(days => a.demote_after_days)
    ORDER BY r.id
    LIMIT 1000
$$;

-- Demoted rungs whose objects can go: demoted over a day ago (sessions that started
-- on the old ladder have finished) and not built again since.
CREATE FUNCTION tessera_demoted_objects_due()
RETURNS TABLE (tenant_id uuid, asset_id uuid, revision_id uuid, rung text)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT r.tenant_id, r.asset_id, r.id, ra.rung
    FROM rung_activity ra
    JOIN revisions r ON r.id = ra.revision_id AND r.tenant_id = ra.tenant_id
    WHERE ra.demoted_at IS NOT NULL AND ra.objects_deleted_at IS NULL
      AND ra.demoted_at < now() - interval '1 day'
      AND NOT (ra.rung = ANY (r.rungs_materialized))
      AND r.purged_at IS NULL
    ORDER BY ra.demoted_at
    LIMIT 1000
$$;

-- Generation-changing jobs left queued or running (a crash between claim and
-- start, or a worker that died), across tenants: for the recovery pass.
CREATE FUNCTION tessera_rung_jobs_in_flight()
RETURNS TABLE (tenant_id uuid, asset_id uuid, revision_id uuid, job_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT j.tenant_id, r.asset_id, j.revision_id, j.id
    FROM jobs j JOIN revisions r ON r.id = j.revision_id AND r.tenant_id = j.tenant_id
    WHERE j.kind IN ('materialize', 'demote') AND j.state IN ('queued', 'running')
    ORDER BY j.created_at
$$;

REVOKE ALL ON FUNCTION tessera_demotion_due() FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_demoted_objects_due() FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_rung_jobs_in_flight() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_demotion_due() TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_demoted_objects_due() TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_rung_jobs_in_flight() TO tessera_app;
