-- Crash recovery: revisions whose job graph has not finished, across tenants. Used
-- at startup by the in-process engine (Temporal resumes its own workflows). Ids only:
-- the caller opens a tenant transaction to read anything else.
CREATE FUNCTION tessera_revisions_in_flight()
RETURNS TABLE (tenant_id uuid, asset_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT r.tenant_id, r.asset_id, r.id FROM revisions r
    JOIN assets a ON a.id = r.asset_id AND a.deleted_at IS NULL
    WHERE r.state IN ('pending', 'probing', 'fast_start_ready', 'encoding')
    ORDER BY r.id
$$;
REVOKE ALL ON FUNCTION tessera_revisions_in_flight() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_revisions_in_flight() TO tessera_app;
CREATE INDEX revisions_in_flight ON revisions (state)
    WHERE state IN ('pending', 'probing', 'fast_start_ready', 'encoding');
