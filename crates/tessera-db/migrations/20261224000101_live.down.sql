CREATE OR REPLACE FUNCTION tessera_revisions_in_flight()
RETURNS TABLE (tenant_id uuid, asset_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT r.tenant_id, r.asset_id, r.id FROM revisions r
    JOIN assets a ON a.id = r.asset_id AND a.deleted_at IS NULL
    WHERE r.state IN ('pending', 'probing', 'fast_start_ready', 'encoding')
    ORDER BY r.id
$$;
DROP FUNCTION IF EXISTS tessera_live_sessions_of(text);
DROP FUNCTION IF EXISTS tessera_live_playback_lookup(text);
DROP FUNCTION IF EXISTS tessera_live_key_lookup(bytea);
DROP TABLE IF EXISTS live_playback_ids;
DROP TABLE IF EXISTS live_sessions;
DROP TABLE IF EXISTS live_streams;
