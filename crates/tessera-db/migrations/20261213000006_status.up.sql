-- Service status (Phase 2 week 24: status page). Aggregates only, across tenants:
-- no tenant can be identified from them.
CREATE FUNCTION tessera_status()
RETURNS TABLE (
    webhooks_pending bigint,
    webhook_oldest_seconds double precision,
    watch_folders_stale bigint,
    revisions_in_flight bigint,
    oldest_in_flight_seconds double precision
)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT
        (SELECT count(*) FROM webhook_deliveries WHERE state = 'pending'),
        (SELECT extract(epoch FROM now() - min(e.created_at))::float8
           FROM webhook_deliveries d JOIN webhook_events e ON e.id = d.event_id
          WHERE d.state = 'pending' AND d.attempts = 0),
        (SELECT count(*) FROM watch_folders WHERE state = 'active' AND last_polled_at < now() - interval '5 minutes'),
        (SELECT count(*) FROM revisions WHERE state IN ('pending', 'probing', 'fast_start_ready', 'encoding')),
        (SELECT extract(epoch FROM now() - min(created_at))::float8 FROM revisions
          WHERE state IN ('pending', 'probing', 'fast_start_ready', 'encoding'))
$$;
REVOKE ALL ON FUNCTION tessera_status() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_status() TO tessera_app;
