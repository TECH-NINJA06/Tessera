-- Open uploads past their expiry, across tenants (the janitor aborts them).
CREATE FUNCTION tessera_uploads_expired()
RETURNS TABLE (tenant_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT u.tenant_id, u.id FROM uploads u
    WHERE u.state = 'open' AND u.expires_at < now()
    ORDER BY u.expires_at
    LIMIT 1000
$$;
REVOKE ALL ON FUNCTION tessera_uploads_expired() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_uploads_expired() TO tessera_app;
