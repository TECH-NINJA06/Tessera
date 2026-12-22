-- SLOs, the status page and customer-origin outages (Phase 3 week 35: "SLO
-- dashboards, on-call, runbooks, status page"; GA: "All SLOs in the Observability
-- section met for 30 consecutive days before launch").
--
-- * `status_samples`: each API node's view of each status component, every minute
--   (30-day uptime per component). Aggregates only: no tenant appears.
-- * `slo_samples`: good and total events per SLI over each sample interval, from
--   the node's counters (availability, segment delivery, video startup).
-- * `status_incidents`, `status_incident_updates`: Tessera's own incidents, posted
--   by operators (public).
-- * `origin_outages`: a customer's storage failing, with the provider's error
--   (spec: "Customer-origin outages are reported separately, with the provider's
--   error, so the customer can see whether their storage or Tessera caused a
--   failure"). Tenant-owned, under row-level security; the public page sees counts.

CREATE TABLE status_samples (
    sampled_at  timestamptz NOT NULL DEFAULT now(),
    node        text NOT NULL,
    component   text NOT NULL,
    status      text NOT NULL CHECK (status IN ('operational', 'degraded', 'outage')),
    PRIMARY KEY (component, sampled_at, node)
);
CREATE INDEX status_samples_at ON status_samples (sampled_at);

CREATE TABLE slo_samples (
    sampled_at  timestamptz NOT NULL DEFAULT now(),
    node        text NOT NULL,
    sli         text NOT NULL,
    good        double precision NOT NULL CHECK (good >= 0),
    total       double precision NOT NULL CHECK (total >= good),
    PRIMARY KEY (sli, sampled_at, node)
);
CREATE INDEX slo_samples_at ON slo_samples (sampled_at);

CREATE TABLE status_incidents (
    id          uuid PRIMARY KEY,
    title       text NOT NULL CHECK (length(title) BETWEEN 1 AND 200),
    impact      text NOT NULL CHECK (impact IN ('none', 'minor', 'major', 'critical')),
    status      text NOT NULL CHECK (status IN ('investigating', 'identified', 'monitoring', 'resolved')),
    components  text[] NOT NULL DEFAULT '{}',
    started_at  timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    CHECK ((status = 'resolved') = (resolved_at IS NOT NULL))
);
CREATE INDEX status_incidents_open ON status_incidents (started_at) WHERE resolved_at IS NULL;

CREATE TABLE status_incident_updates (
    id          uuid PRIMARY KEY,
    incident_id uuid NOT NULL REFERENCES status_incidents (id) ON DELETE CASCADE,
    status      text NOT NULL CHECK (status IN ('investigating', 'identified', 'monitoring', 'resolved')),
    message     text NOT NULL CHECK (length(message) BETWEEN 1 AND 4000),
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX status_incident_updates_incident ON status_incident_updates (incident_id, created_at);

GRANT SELECT, INSERT, UPDATE, DELETE ON status_samples, slo_samples TO tessera_app;
GRANT SELECT, INSERT, UPDATE ON status_incidents, status_incident_updates TO tessera_app;

CREATE TABLE origin_outages (
    id            uuid PRIMARY KEY,
    tenant_id     uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    connection_id uuid NOT NULL,
    provider      text NOT NULL,
    -- The provider's error: Tessera's stable code and the provider's message.
    code          text NOT NULL,
    message       text NOT NULL,
    errors        bigint NOT NULL DEFAULT 1 CHECK (errors > 0),
    started_at    timestamptz NOT NULL DEFAULT now(),
    last_seen_at  timestamptz NOT NULL DEFAULT now(),
    resolved_at   timestamptz,
    FOREIGN KEY (connection_id, tenant_id) REFERENCES connections (id, tenant_id) ON DELETE CASCADE
);
-- At most one open outage per connection.
CREATE UNIQUE INDEX origin_outages_open ON origin_outages (tenant_id, connection_id) WHERE resolved_at IS NULL;
CREATE INDEX origin_outages_recent ON origin_outages (tenant_id, started_at DESC);
ALTER TABLE origin_outages ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON origin_outages
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE ON origin_outages TO tessera_app;

-- Open customer-origin outages per provider, across tenants: counts only, for the
-- public status page and the `tessera_origin_outages_open` gauge.
CREATE FUNCTION tessera_origin_outage_summary()
RETURNS TABLE (provider text, open bigint)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT provider, count(*) FROM origin_outages WHERE resolved_at IS NULL GROUP BY provider ORDER BY provider
$$;

-- Close outages with no error for `quiet_s` seconds; forget resolved ones after
-- 90 days. Returns how many were closed.
CREATE FUNCTION tessera_origin_outages_sweep(quiet_s double precision)
RETURNS bigint
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    closed bigint;
BEGIN
    UPDATE origin_outages SET resolved_at = last_seen_at
     WHERE resolved_at IS NULL AND last_seen_at < now() - make_interval(secs => quiet_s);
    GET DIAGNOSTICS closed = ROW_COUNT;
    DELETE FROM origin_outages WHERE resolved_at < now() - interval '90 days';
    RETURN closed;
END
$$;

-- The job queue by stage: revisions in flight by state, and rung jobs (materialize,
-- demote) queued or running. Aggregates only.
CREATE FUNCTION tessera_job_queue()
RETURNS TABLE (stage text, depth bigint, oldest_seconds double precision)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT s.stage, count(r.id), extract(epoch FROM now() - min(r.created_at))::float8
      FROM unnest(ARRAY['pending', 'probing', 'fast_start_ready', 'encoding']) AS s(stage)
      LEFT JOIN revisions r ON r.state = s.stage
     GROUP BY s.stage
    UNION ALL
    SELECT 'rung_jobs', count(*), extract(epoch FROM now() - min(created_at))::float8
      FROM jobs WHERE kind IN ('materialize', 'demote') AND state IN ('queued', 'running')
$$;

-- Job SLIs since `since` (spec: "Fast-start ready, files up to 1 h, Tier A: p95
-- within 1x media duration"; "Full ladder ready, Tier A, eager: p95 within 2x"):
-- per SLI, eligible revisions that finished the stage (good when within the
-- bound) plus those still in flight past it (bad). Failed revisions are counted by
-- the job failure metrics, not here. Aggregates only.
CREATE FUNCTION tessera_slo_jobs(since timestamptz)
RETURNS TABLE (sli text, good bigint, total bigint)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    WITH base AS (
        SELECT r.state, r.created_at, r.committed_at, a.storage_policy,
               (a.metadata->>'duration_s')::float8 AS duration_s,
               (SELECT min(j.finished_at) FROM jobs j
                 WHERE j.revision_id = r.id AND j.kind = 'fast_start' AND j.state = 'succeeded') AS fast_start_at
          FROM revisions r
          JOIN assets a ON a.id = r.asset_id
          JOIN connections c ON c.id = a.connection_id
         WHERE r.created_at >= since AND c.tier = 'A'
           AND (a.metadata->>'duration_s') IS NOT NULL AND (a.metadata->>'duration_s')::float8 > 0
    ),
    fast AS (
        SELECT CASE
                 WHEN fast_start_at IS NOT NULL THEN extract(epoch FROM fast_start_at - created_at) <= duration_s
                 WHEN state IN ('pending', 'probing') AND extract(epoch FROM now() - created_at) > duration_s THEN false
               END AS ok
          FROM base WHERE duration_s <= 3600
    ),
    ladder AS (
        SELECT CASE
                 WHEN committed_at IS NOT NULL THEN extract(epoch FROM committed_at - created_at) <= 2 * duration_s
                 WHEN state IN ('pending', 'probing', 'fast_start_ready', 'encoding')
                      AND extract(epoch FROM now() - created_at) > 2 * duration_s THEN false
               END AS ok
          FROM base WHERE storage_policy = 'eager'
    )
    SELECT 'fast_start', count(*) FILTER (WHERE ok), count(ok) FROM fast
    UNION ALL
    SELECT 'full_ladder', count(*) FILTER (WHERE ok), count(ok) FROM ladder
$$;

-- Webhook SLI since `since` (spec: "Webhook delivery p99 under 60 s from event"):
-- first attempts that succeeded, good within 60 s, plus events still waiting for a
-- first attempt after 60 s (bad). Deliveries whose first attempt the customer's
-- endpoint refused are the endpoint's, not Tessera's. Aggregates only.
CREATE FUNCTION tessera_slo_webhooks(since timestamptz)
RETURNS TABLE (good bigint, total bigint)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT count(*) FILTER (WHERE d.state = 'succeeded' AND d.attempts = 1
                              AND extract(epoch FROM d.last_attempt_at - e.created_at) <= 60),
           count(*) FILTER (WHERE (d.state = 'succeeded' AND d.attempts = 1)
                              OR (d.state = 'pending' AND d.attempts = 0 AND e.created_at < now() - interval '60 seconds'))
      FROM webhook_deliveries d JOIN webhook_events e ON e.id = d.event_id
     WHERE e.created_at >= since
$$;

REVOKE ALL ON FUNCTION tessera_origin_outage_summary() FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_origin_outages_sweep(double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_job_queue() FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_slo_jobs(timestamptz) FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_slo_webhooks(timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_origin_outage_summary() TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_origin_outages_sweep(double precision) TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_job_queue() TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_slo_jobs(timestamptz) TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_slo_webhooks(timestamptz) TO tessera_app;
