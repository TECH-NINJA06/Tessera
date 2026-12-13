//! Dashboard users, sessions and billing state (Phase 2 week 23).

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

pub struct Signup<'a> {
    pub tenant_id: Uuid,
    pub name: &'a str,
    pub wrapped_dek: &'a [u8],
    pub dek_wrapper: &'a str,
    pub user_id: Uuid,
    pub email: &'a str,
    pub password_hash: &'a str,
    pub verify_sha256: &'a [u8],
    pub key_id: &'a str,
    pub key_sha256: &'a [u8],
}

/// Tenant, user and API key together (`tessera_signup`). A taken email is a unique
/// violation on `users_email`.
pub async fn signup(conn: &mut PgConnection, s: &Signup<'_>) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT tessera_signup($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)")
        .bind(s.tenant_id)
        .bind(s.name)
        .bind(s.wrapped_dek)
        .bind(s.dek_wrapper)
        .bind(s.user_id)
        .bind(s.email)
        .bind(s.password_hash)
        .bind(s.verify_sha256)
        .bind(s.key_id)
        .bind(s.key_sha256)
        .execute(conn)
        .await
        .map(|_| ())
}

pub const EMAIL_INDEX: &str = "users_email";

#[derive(Debug, Clone, FromRow)]
pub struct LoginRow {
    pub user_id: Uuid,
    pub tenant_id: Uuid,
    pub password_hash: String,
    pub verified: bool,
    pub tenant_disabled: bool,
}

pub async fn login_lookup(conn: &mut PgConnection, email: &str) -> Result<Option<LoginRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_login_lookup($1)")
        .bind(email)
        .fetch_optional(conn)
        .await
}

#[derive(Debug, Clone, FromRow)]
pub struct SessionRow {
    pub user_id: Uuid,
    pub tenant_id: Uuid,
    pub valid: bool,
    pub tenant_disabled: bool,
}

pub async fn session_lookup(conn: &mut PgConnection, token_sha256: &[u8]) -> Result<Option<SessionRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_session_lookup($1)")
        .bind(token_sha256)
        .fetch_optional(conn)
        .await
}

pub async fn insert_session(
    conn: &mut PgConnection,
    tenant: Uuid,
    user: Uuid,
    token_sha256: &[u8],
    expires_at: OffsetDateTime,
) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO user_sessions (token_sha256, user_id, tenant_id, expires_at) VALUES ($1, $2, $3, $4)")
        .bind(token_sha256)
        .bind(user)
        .bind(tenant)
        .bind(expires_at)
        .execute(&mut *conn)
        .await?;
    sqlx::query("UPDATE users SET last_login_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(user)
        .execute(conn)
        .await
        .map(|_| ())
}

pub async fn revoke_session(conn: &mut PgConnection, tenant: Uuid, token_sha256: &[u8]) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE user_sessions SET revoked_at = now() WHERE tenant_id = $1 AND token_sha256 = $2")
        .bind(tenant)
        .bind(token_sha256)
        .execute(conn)
        .await
        .map(|_| ())
}

/// The tenant whose user just verified their email.
pub async fn verify_email(conn: &mut PgConnection, token_sha256: &[u8]) -> Result<Option<Uuid>, sqlx::Error> {
    sqlx::query_scalar("SELECT tessera_verify_email($1)")
        .bind(token_sha256)
        .fetch_one(conn)
        .await
}

#[derive(Debug, Clone, FromRow)]
pub struct UserRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub email: String,
    pub role: String,
    pub email_verified_at: Option<OffsetDateTime>,
    pub created_at: OffsetDateTime,
}

pub async fn get_user(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<UserRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, tenant_id, email, role, email_verified_at, created_at FROM users WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}

/// A tenant that signed up and has not verified an email yet (tenants made by the
/// admin path have no users and count as verified).
pub async fn unverified(conn: &mut PgConnection, tenant: Uuid) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM users WHERE tenant_id = $1)
            AND NOT EXISTS (SELECT 1 FROM users WHERE tenant_id = $1 AND email_verified_at IS NOT NULL)",
    )
    .bind(tenant)
    .fetch_one(conn)
    .await
}

pub async fn set_billing(
    conn: &mut PgConnection,
    tenant: Uuid,
    plan: &str,
    customer: Option<&str>,
    subscription: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE tenants SET plan = $2, stripe_customer_id = coalesce($3, stripe_customer_id),
                stripe_subscription_id = $4, plan_changed_at = now(),
                billing_reported_through = coalesce(billing_reported_through, now())
         WHERE id = $1",
    )
    .bind(tenant)
    .bind(plan)
    .bind(customer)
    .bind(subscription)
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn tenant_by_stripe_customer(conn: &mut PgConnection, customer: &str) -> Result<Option<Uuid>, sqlx::Error> {
    sqlx::query_scalar("SELECT tessera_tenant_by_stripe_customer($1)")
        .bind(customer)
        .fetch_one(conn)
        .await
}

pub async fn billable_tenants(conn: &mut PgConnection) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar("SELECT id FROM tessera_billable_tenants()").fetch_all(conn).await
}

#[derive(Debug, Clone, FromRow)]
pub struct BillingRow {
    pub plan: String,
    pub stripe_customer_id: Option<String>,
    pub stripe_subscription_id: Option<String>,
    pub billing_reported_through: Option<OffsetDateTime>,
}

pub async fn billing(conn: &mut PgConnection, tenant: Uuid) -> Result<BillingRow, sqlx::Error> {
    sqlx::query_as(
        "SELECT plan, stripe_customer_id, stripe_subscription_id, billing_reported_through FROM tenants WHERE id = $1",
    )
    .bind(tenant)
    .fetch_one(conn)
    .await
}

pub async fn set_reported_through(conn: &mut PgConnection, tenant: Uuid, through: OffsetDateTime) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE tenants SET billing_reported_through = $2 WHERE id = $1")
        .bind(tenant)
        .bind(through)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Total of one usage kind over `[from, to)`.
pub async fn usage_total(conn: &mut PgConnection, tenant: Uuid, kind: &str, from: OffsetDateTime, to: OffsetDateTime) -> Result<f64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT coalesce(sum(quantity), 0)::float8 FROM usage_events
         WHERE tenant_id = $1 AND kind = $2 AND occurred_at >= $3 AND occurred_at < $4",
    )
    .bind(tenant)
    .bind(kind)
    .bind(from)
    .bind(to)
    .fetch_one(conn)
    .await
}
