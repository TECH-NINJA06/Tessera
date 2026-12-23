-- Customer-VPC workers (Phase 4): pools in customers' accounts, their mTLS certificates, credential-less connections.
CREATE TABLE vpc_pools (
    id           uuid PRIMARY KEY,
    tenant_id    uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    name         text NOT NULL CHECK (length(name) BETWEEN 1 AND 100),
    region       text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    revoked_at   timestamptz,
    last_seen_at timestamptz,
    UNIQUE (tenant_id, name)
);
ALTER TABLE vpc_pools ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON vpc_pools
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT ON vpc_pools TO tessera_app;
GRANT UPDATE (last_seen_at) ON vpc_pools TO tessera_app;

-- One row per issued client certificate; the id is the certificate serial.
CREATE TABLE vpc_pool_certs (
    id          uuid PRIMARY KEY,
    pool_id     uuid NOT NULL REFERENCES vpc_pools (id) ON DELETE CASCADE,
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    fingerprint bytea NOT NULL UNIQUE CHECK (length(fingerprint) = 32),
    not_after   timestamptz NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
CREATE INDEX vpc_pool_certs_pool ON vpc_pool_certs (pool_id);
ALTER TABLE vpc_pool_certs ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON vpc_pool_certs
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT ON vpc_pool_certs TO tessera_app;

-- The certificate authority for pool certificates. Its key is sealed under a data key wrapped by the master key.
CREATE TABLE vpc_ca (
    id          smallint PRIMARY KEY CHECK (id = 1),
    cert_pem    text NOT NULL,
    key_sealed  bytea NOT NULL,
    dek_wrapped bytea NOT NULL,
    key_wrapper text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON vpc_ca FROM PUBLIC;

-- Gateway handshake: a client certificate's SHA-256 to its pool, across tenants.
CREATE FUNCTION tessera_vpc_cert_lookup(p_fingerprint bytea)
RETURNS TABLE (cert_id uuid, pool_id uuid, tenant_id uuid, pool_name text, not_after timestamptz, cert_revoked boolean, pool_revoked boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT c.id, c.pool_id, c.tenant_id, p.name, c.not_after, c.revoked_at IS NOT NULL, p.revoked_at IS NOT NULL
    FROM vpc_pool_certs c JOIN vpc_pools p ON p.id = c.pool_id
    WHERE c.fingerprint = p_fingerprint
$$;
REVOKE ALL ON FUNCTION tessera_vpc_cert_lookup(bytea) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_vpc_cert_lookup(bytea) TO tessera_app;

-- A customer-held connection stores no credentials in D0 and names the pool that holds them.
ALTER TABLE connections
    ADD COLUMN credentials_location text NOT NULL DEFAULT 'tessera' CHECK (credentials_location IN ('tessera', 'customer')),
    ADD COLUMN vpc_pool_id uuid REFERENCES vpc_pools (id),
    ADD CONSTRAINT connections_customer_held CHECK (
        credentials_location = 'tessera' OR (credentials IS NULL AND vpc_pool_id IS NOT NULL));

ALTER TABLE usage_events DROP CONSTRAINT usage_events_kind_check;
ALTER TABLE usage_events ADD CONSTRAINT usage_events_kind_check CHECK (kind IN (
    'encode.source_minutes', 'encode.rendition_minutes', 'storage.bytes_written', 'delivery.bytes', 'delivery.requests', 'upload.bytes',
    'streaming.bytes_evicted', 'streaming.objects_evicted', 'streaming.bytes_restored', 'writeback.bytes',
    'vpc.worker_seconds', 'vpc.jobs', 'vpc.source_bytes_read', 'vpc.bytes_written'));
