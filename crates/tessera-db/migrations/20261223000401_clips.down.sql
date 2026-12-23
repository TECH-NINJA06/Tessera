DROP FUNCTION IF EXISTS tessera_playback_lookup(text);
CREATE FUNCTION tessera_playback_lookup(p_id text)
RETURNS TABLE (tenant_id uuid, asset_id uuid, policy text, allowed_origins text[], disabled boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT p.tenant_id, p.asset_id, p.policy, p.allowed_origins,
           p.disabled_at IS NOT NULL OR a.deleted_at IS NOT NULL OR t.disabled_at IS NOT NULL
    FROM playback_ids p
    JOIN assets a ON a.id = p.asset_id
    JOIN tenants t ON t.id = p.tenant_id
    WHERE p.id = p_id
$$;
REVOKE ALL ON FUNCTION tessera_playback_lookup(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_playback_lookup(text) TO tessera_app;
DELETE FROM playback_ids WHERE clip_id IS NOT NULL;
ALTER TABLE playback_ids DROP COLUMN IF EXISTS clip_id;
DROP TABLE IF EXISTS clips;
