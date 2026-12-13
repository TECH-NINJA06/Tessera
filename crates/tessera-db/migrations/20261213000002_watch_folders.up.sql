-- Watch folders and change feeds (Phase 2 week 21; spec: "POST /v1/watch-folders:
-- watch a path; new files become assets"; "Change feeds: S3 event notifications,
-- GCS Pub/Sub, Drive changes.watch, local inotify via agent; normalized into one
-- event stream").
--
-- * watch_folders: what to watch (an object-store prefix, or a Drive folder id), how
--   to process what appears there, and the feed's cursor (Drive's page token).
-- * watch_items: every file the feed has seen in a folder, with its version and when
--   it stopped changing; a file becomes an asset once it has been stable for the
--   folder's settle time (an upload still in progress is not ingested).

CREATE TABLE watch_folders (
    id               uuid PRIMARY KEY,
    tenant_id        uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    connection_id    uuid NOT NULL,
    -- Object stores and fs: a prefix ('' is the whole bucket). Drive: the folder id.
    path             text NOT NULL CHECK (length(path) <= 1024),
    feed             text NOT NULL CHECK (feed IN ('listing', 'drive_changes')),
    recursive        boolean NOT NULL DEFAULT true,
    storage_policy   text CHECK (storage_policy IN ('eager', 'lazy', 'archive')),
    ladder           jsonb,
    settle_seconds   integer NOT NULL DEFAULT 10 CHECK (settle_seconds BETWEEN 0 AND 86400),
    -- Feed position (Drive: {"page_token": ...}); NULL until the first poll.
    cursor           jsonb,
    state            text NOT NULL CHECK (state IN ('active', 'deleted')),
    last_polled_at   timestamptz,
    last_error       jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    deleted_at       timestamptz,
    UNIQUE (id, tenant_id),
    FOREIGN KEY (connection_id, tenant_id) REFERENCES connections (id, tenant_id)
);
CREATE INDEX watch_folders_tenant ON watch_folders (tenant_id, id);
CREATE INDEX watch_folders_active ON watch_folders (last_polled_at) WHERE state = 'active';

CREATE TABLE watch_items (
    watch_folder_id     uuid NOT NULL,
    tenant_id           uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    -- The asset source path: an object path, or `drive:<file id>`.
    key                 text NOT NULL,
    version             text,
    size                bigint,
    first_seen_at       timestamptz NOT NULL DEFAULT now(),
    -- When (version, size) last changed.
    stable_since        timestamptz NOT NULL DEFAULT now(),
    -- Present when the folder was created and not ingested (include_existing = false).
    baseline            boolean NOT NULL DEFAULT false,
    asset_id            uuid,
    registered_version  text,
    registered_at       timestamptz,
    PRIMARY KEY (watch_folder_id, key),
    FOREIGN KEY (watch_folder_id, tenant_id) REFERENCES watch_folders (id, tenant_id) ON DELETE CASCADE
);

ALTER TABLE assets ADD COLUMN watch_folder_id uuid;

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['watch_folders', 'watch_items']
    LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (tenant_id = tessera_current_tenant()) '
            'WITH CHECK (tenant_id = tessera_current_tenant())', t);
    END LOOP;
END $$;
GRANT SELECT, INSERT, UPDATE, DELETE ON watch_folders, watch_items TO tessera_app;

-- Active watch folders not polled for `every` seconds, across tenants.
CREATE FUNCTION tessera_watch_due(every integer)
RETURNS TABLE (tenant_id uuid, id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT w.tenant_id, w.id FROM watch_folders w
    WHERE w.state = 'active'
      AND (w.last_polled_at IS NULL OR w.last_polled_at < now() - make_interval(secs => every))
    ORDER BY w.last_polled_at NULLS FIRST
    LIMIT 1000
$$;
REVOKE ALL ON FUNCTION tessera_watch_due(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_watch_due(integer) TO tessera_app;
