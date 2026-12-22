-- Phase 3 week 33: "Penetration test and fixes; key rotation; deletion workflow".
--
-- * `workers` and `credential_grants`: least privilege for job workers. A remote
--   worker holds no master key; it authenticates with its own token and receives
--   short-lived credential grants, sealed to its grant key, for revisions that have
--   work in flight. Every grant is recorded.
-- * `webhook_endpoints.previous_secret`: secret rotation with an overlap window
--   (deliveries carry both signatures until it ends).
-- * `idempotency_keys.sealed`: stored responses (which can hold one-time secrets)
--   are sealed with the tenant's data key.
-- * `deletion_requests` and `deletion_receipts`: account deletion on request (spec:
--   "deletion on request (D0, D2, D3, Tessera-created folders)"). Receipts outlive
--   the tenant row and carry the email-ready `account.deleted` event.

CREATE TABLE workers (
    id                 uuid PRIMARY KEY,
    name               text NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    -- The region the worker runs in; grants follow the tenant's region pinning.
    region             text,
    token_sha256       bytea NOT NULL CHECK (length(token_sha256) = 32),
    -- The worker's grant key (derived from its token), wrapped by the master key.
    grant_key_wrapped  bytea NOT NULL,
    key_wrapper        text NOT NULL,
    created_at         timestamptz NOT NULL DEFAULT now(),
    revoked_at         timestamptz
);
-- Not tenant data: the owner manages workers; the API reads one row by id.
REVOKE ALL ON workers FROM PUBLIC;

CREATE TABLE credential_grants (
    id             uuid PRIMARY KEY,
    tenant_id      uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    worker_id      uuid NOT NULL REFERENCES workers (id) ON DELETE CASCADE,
    revision_id    uuid NOT NULL,
    connection_id  uuid NOT NULL,
    issued_at      timestamptz NOT NULL DEFAULT now(),
    expires_at     timestamptz NOT NULL
);
CREATE INDEX credential_grants_tenant ON credential_grants (tenant_id, issued_at);
ALTER TABLE credential_grants ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON credential_grants
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT ON credential_grants TO tessera_app;

CREATE FUNCTION tessera_worker_lookup(p_id uuid)
RETURNS TABLE (id uuid, region text, token_sha256 bytea, grant_key_wrapped bytea, key_wrapper text, revoked boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT w.id, w.region, w.token_sha256, w.grant_key_wrapped, w.key_wrapper, w.revoked_at IS NOT NULL
    FROM workers w WHERE w.id = p_id
$$;
REVOKE ALL ON FUNCTION tessera_worker_lookup(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_worker_lookup(uuid) TO tessera_app;

ALTER TABLE webhook_endpoints ADD COLUMN previous_secret bytea;
ALTER TABLE webhook_endpoints ADD COLUMN previous_secret_expires_at timestamptz;

ALTER TABLE idempotency_keys ADD COLUMN sealed boolean NOT NULL DEFAULT false;

CREATE TABLE deletion_requests (
    id                   uuid PRIMARY KEY,
    tenant_id            uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    user_id              uuid NOT NULL,
    confirmation_sha256  bytea NOT NULL CHECK (length(confirmation_sha256) = 32),
    created_at           timestamptz NOT NULL DEFAULT now(),
    expires_at           timestamptz NOT NULL,
    confirmed_at         timestamptz
);
ALTER TABLE deletion_requests ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON deletion_requests
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE ON deletion_requests TO tessera_app;

-- No foreign key: the receipt stays after the tenant is gone.
CREATE TABLE deletion_receipts (
    id                uuid PRIMARY KEY,
    tenant_id         uuid NOT NULL,
    token_sha256      bytea NOT NULL CHECK (length(token_sha256) = 32),
    state             text NOT NULL CHECK (state IN ('running', 'completed', 'failed')),
    delete_storage    boolean NOT NULL,
    -- What was deleted, step by step.
    receipt           jsonb NOT NULL,
    -- Email-ready event: the account's address and the `account.deleted` event, for
    -- the mailer (an outbox row; `notified_at` once sent).
    notify_email      text,
    event             jsonb,
    notified_at       timestamptz,
    created_at        timestamptz NOT NULL DEFAULT now(),
    completed_at      timestamptz
);
ALTER TABLE deletion_receipts ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON deletion_receipts
    USING (tenant_id = tessera_current_tenant()) WITH CHECK (tenant_id = tessera_current_tenant());
GRANT SELECT, INSERT, UPDATE ON deletion_receipts TO tessera_app;

-- The receipt is fetched with its own token, after the tenant (and every API key
-- and session) is gone.
CREATE FUNCTION tessera_deletion_receipt(p_id uuid)
RETURNS TABLE (tenant_id uuid, token_sha256 bytea, state text, receipt jsonb, created_at timestamptz, completed_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT r.tenant_id, r.token_sha256, r.state, r.receipt, r.created_at, r.completed_at
    FROM deletion_receipts r WHERE r.id = p_id
$$;

-- The last step of an account deletion: the tenant row, and with it (ON DELETE
-- CASCADE) every D0 row of the tenant. Only the tenant the transaction is confined
-- to, and only with a confirmed deletion request.
CREATE FUNCTION tessera_delete_tenant(p_tenant uuid)
RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE n bigint;
BEGIN
    IF p_tenant IS DISTINCT FROM tessera_current_tenant() THEN
        RAISE EXCEPTION 'tenant mismatch' USING ERRCODE = '42501';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM deletion_requests d WHERE d.tenant_id = p_tenant AND d.confirmed_at IS NOT NULL) THEN
        RAISE EXCEPTION 'no confirmed deletion request' USING ERRCODE = '42501';
    END IF;
    DELETE FROM tenants WHERE id = p_tenant;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;
REVOKE ALL ON FUNCTION tessera_deletion_receipt(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION tessera_delete_tenant(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION tessera_deletion_receipt(uuid) TO tessera_app;
GRANT EXECUTE ON FUNCTION tessera_delete_tenant(uuid) TO tessera_app;
