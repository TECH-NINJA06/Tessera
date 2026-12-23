-- Phase 4 semantic clips: a saved time window of one pinned revision; no media of its own.
CREATE TABLE clips (
    id                 uuid PRIMARY KEY,
    tenant_id          uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    asset_id           uuid NOT NULL,
    revision_id        uuid NOT NULL,
    title              text CHECK (length(title) <= 200),
    requested_start_s  double precision NOT NULL,
    requested_end_s    double precision NOT NULL,
    start_s            double precision NOT NULL CHECK (start_s >= 0),
    end_s              double precision NOT NULL CHECK (end_s > start_s),
    segments           integer NOT NULL CHECK (segments >= 1),
    source             jsonb NOT NULL DEFAULT '{}',
    created_by         text NOT NULL,
    created_at         timestamptz NOT NULL DEFAULT now(),
    UNIQUE (id, tenant_id),
    FOREIGN KEY (asset_id, tenant_id) REFERENCES assets (id, tenant_id) ON DELETE CASCADE,
    FOREIGN KEY (revision_id, tenant_id) REFERENCES revisions (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX clips_tenant ON clips (tenant_id, id);
CREATE INDEX clips_asset ON clips (asset_id);
ALTER TABLE clips ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON clips
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, DELETE ON clips TO tessera_app;

-- A clip's playback id plays only the clip (its own token scope); deleting the clip deletes it.
ALTER TABLE playback_ids ADD COLUMN clip_id uuid;
ALTER TABLE playback_ids ADD CONSTRAINT playback_ids_clip_fk
    FOREIGN KEY (clip_id, tenant_id) REFERENCES clips (id, tenant_id) ON DELETE CASCADE;
CREATE INDEX playback_ids_clip ON playback_ids (clip_id) WHERE clip_id IS NOT NULL;

DROP FUNCTION tessera_playback_lookup(text);
CREATE FUNCTION tessera_playback_lookup(p_id text)
RETURNS TABLE (tenant_id uuid, asset_id uuid, policy text, allowed_origins text[], disabled boolean, clip_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT p.tenant_id, p.asset_id, p.policy, p.allowed_origins,
           p.disabled_at IS NOT NULL OR a.deleted_at IS NOT NULL OR t.disabled_at IS NOT NULL,
           p.clip_id
    FROM playback_ids p
    JOIN assets a ON a.id = p.asset_id
    JOIN tenants t ON t.id = p.tenant_id
    WHERE p.id = p_id
$$;
REVOKE ALL ON FUNCTION tessera_playback_lookup(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_playback_lookup(text) TO tessera_app;
