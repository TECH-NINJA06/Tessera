-- Self-serve accounts and billing (Phase 2 week 23; spec: "Sign-up, email
-- verification, free-tier limits, Stripe billing in test mode").
--
-- * users / user_sessions: people who sign in to the dashboard. Passwords are
--   argon2 hashes; session tokens and email-verification tokens are stored as
--   SHA-256 only.
-- * tenants: Stripe customer and subscription, and how far usage has been reported
--   to Stripe's meters.
-- * SECURITY DEFINER functions for what happens before a tenant is known (sign-up,
--   login, session lookup, email verification, Stripe webhooks); each touches only
--   the rows it names, like tessera_auth_lookup.

CREATE TABLE users (
    id                    uuid PRIMARY KEY,
    tenant_id             uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    email                 text NOT NULL CHECK (length(email) BETWEEN 3 AND 254),
    password_hash         text NOT NULL,
    role                  text NOT NULL DEFAULT 'owner' CHECK (role IN ('owner', 'member')),
    verify_token_sha256   bytea,
    email_verified_at     timestamptz,
    created_at            timestamptz NOT NULL DEFAULT now(),
    last_login_at         timestamptz,
    UNIQUE (id, tenant_id)
);
CREATE UNIQUE INDEX users_email ON users (lower(email));

CREATE TABLE user_sessions (
    token_sha256  bytea PRIMARY KEY CHECK (length(token_sha256) = 32),
    user_id       uuid NOT NULL,
    tenant_id     uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL,
    revoked_at    timestamptz,
    FOREIGN KEY (user_id, tenant_id) REFERENCES users (id, tenant_id) ON DELETE CASCADE
);
CREATE INDEX user_sessions_user ON user_sessions (user_id);

ALTER TABLE tenants ADD COLUMN stripe_customer_id text;
ALTER TABLE tenants ADD COLUMN stripe_subscription_id text;
ALTER TABLE tenants ADD COLUMN plan_changed_at timestamptz;
ALTER TABLE tenants ADD COLUMN billing_reported_through timestamptz;
CREATE UNIQUE INDEX tenants_stripe_customer ON tenants (stripe_customer_id) WHERE stripe_customer_id IS NOT NULL;

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['users', 'user_sessions']
    LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (tenant_id = tessera_current_tenant()) '
            'WITH CHECK (tenant_id = tessera_current_tenant())', t);
    END LOOP;
END $$;
GRANT SELECT, INSERT, UPDATE, DELETE ON users, user_sessions TO tessera_app;

-- Sign-up: a tenant, its first user and its first API key, together. Fails on a
-- duplicate email (unique index), so an email has one account.
CREATE FUNCTION tessera_signup(
    p_tenant uuid, p_name text, p_wrapped_dek bytea, p_dek_wrapper text,
    p_user uuid, p_email text, p_password_hash text, p_verify_sha256 bytea,
    p_key_id text, p_key_sha256 bytea)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
BEGIN
    INSERT INTO tenants (id, name, wrapped_dek, dek_wrapper) VALUES (p_tenant, p_name, p_wrapped_dek, p_dek_wrapper);
    INSERT INTO users (id, tenant_id, email, password_hash, verify_token_sha256)
        VALUES (p_user, p_tenant, p_email, p_password_hash, p_verify_sha256);
    INSERT INTO api_keys (id, tenant_id, name, secret_sha256) VALUES (p_key_id, p_tenant, 'default', p_key_sha256);
END $$;

CREATE FUNCTION tessera_login_lookup(p_email text)
RETURNS TABLE (user_id uuid, tenant_id uuid, password_hash text, verified boolean, tenant_disabled boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT u.id, u.tenant_id, u.password_hash, u.email_verified_at IS NOT NULL, t.disabled_at IS NOT NULL
    FROM users u JOIN tenants t ON t.id = u.tenant_id
    WHERE lower(u.email) = lower(p_email)
$$;

CREATE FUNCTION tessera_session_lookup(p_token_sha256 bytea)
RETURNS TABLE (user_id uuid, tenant_id uuid, valid boolean, tenant_disabled boolean)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT s.user_id, s.tenant_id, s.revoked_at IS NULL AND s.expires_at > now(), t.disabled_at IS NOT NULL
    FROM user_sessions s JOIN tenants t ON t.id = s.tenant_id
    WHERE s.token_sha256 = p_token_sha256
$$;

-- Returns the verified user's tenant, or nothing for an unknown token.
CREATE FUNCTION tessera_verify_email(p_token_sha256 bytea)
RETURNS uuid
LANGUAGE sql SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    UPDATE users SET email_verified_at = coalesce(email_verified_at, now()), verify_token_sha256 = NULL
    WHERE verify_token_sha256 = p_token_sha256
    RETURNING tenant_id
$$;

CREATE FUNCTION tessera_tenant_by_stripe_customer(p_customer text)
RETURNS uuid
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT id FROM tenants WHERE stripe_customer_id = p_customer
$$;

-- Paid tenants with a Stripe customer: their usage goes to Stripe's meters.
CREATE FUNCTION tessera_billable_tenants()
RETURNS TABLE (id uuid)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT id FROM tenants WHERE plan <> 'free' AND stripe_customer_id IS NOT NULL AND disabled_at IS NULL
$$;

DO $$
DECLARE f text;
BEGIN
    FOREACH f IN ARRAY ARRAY[
        'tessera_signup(uuid, text, bytea, text, uuid, text, text, bytea, text, bytea)',
        'tessera_login_lookup(text)', 'tessera_session_lookup(bytea)', 'tessera_verify_email(bytea)',
        'tessera_tenant_by_stripe_customer(text)', 'tessera_billable_tenants()']
    LOOP
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', f);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO tessera_app', f);
    END LOOP;
END $$;
