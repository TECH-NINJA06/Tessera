-- Viewer QoE beacons (Phase 2 week 22; spec: "Player beacons every 10 s plus on
-- events: startup time, rebuffer count and duration, bitrate switches, dropped
-- frames, fatal errors, rung and CDN used"). Stored in D0 until the ClickHouse
-- store of the analytics phase; kept 90 days.

CREATE TABLE qoe_beacons (
    id           bigserial PRIMARY KEY,
    tenant_id    uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    asset_id     uuid NOT NULL,
    playback_id  text NOT NULL,
    session_id   text NOT NULL CHECK (length(session_id) BETWEEN 8 AND 64),
    event        text NOT NULL CHECK (event IN ('start', 'heartbeat', 'rebuffer', 'bitrate', 'error', 'end')),
    received_at  timestamptz NOT NULL DEFAULT now(),
    data         jsonb NOT NULL
);
CREATE INDEX qoe_beacons_asset ON qoe_beacons (tenant_id, asset_id, received_at);
CREATE INDEX qoe_beacons_session ON qoe_beacons (session_id);
CREATE INDEX qoe_beacons_age ON qoe_beacons (received_at);
ALTER TABLE qoe_beacons ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON qoe_beacons
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, DELETE ON qoe_beacons TO tessera_app;
GRANT USAGE ON SEQUENCE qoe_beacons_id_seq TO tessera_app;
