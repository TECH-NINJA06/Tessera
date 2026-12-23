-- Phase 4 P2P delivery: per-playback-id opt-in and the swarm epoch (bumped to revoke every swarm token).
CREATE TABLE p2p_settings (
    playback_id text PRIMARY KEY REFERENCES playback_ids (id) ON DELETE CASCADE,
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    enabled     boolean NOT NULL DEFAULT false,
    epoch       bigint NOT NULL DEFAULT 1 CHECK (epoch >= 1),
    updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX p2p_settings_tenant ON p2p_settings (tenant_id);
ALTER TABLE p2p_settings ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON p2p_settings
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE ON p2p_settings TO tessera_app;
