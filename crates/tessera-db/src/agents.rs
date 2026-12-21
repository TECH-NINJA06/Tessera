//! Local agents (Tier C): enrollment token hashes and presence, per connection.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

/// An agent connection's presence. The token hash is never selected.
#[derive(Debug, Clone, FromRow)]
pub struct AgentRow {
    pub connection_id: Uuid,
    pub tenant_id: Uuid,
    pub token_created_at: OffsetDateTime,
    pub online: bool,
    pub session_id: Option<Uuid>,
    pub relay: Option<String>,
    pub agent_version: Option<String>,
    pub os: Option<String>,
    pub roots: Option<Json<Value>>,
    pub connected_at: Option<OffsetDateTime>,
    pub last_seen: Option<OffsetDateTime>,
}

const COLUMNS: &str = "connection_id, tenant_id, token_created_at, online, session_id, relay, agent_version, os, roots, connected_at, last_seen";

/// Store a (new) enrollment token hash for a connection; a previous token stops
/// working at once.
pub async fn set_token(conn: &mut PgConnection, tenant: Uuid, connection: Uuid, token_sha256: &[u8; 32]) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO agents (connection_id, tenant_id, token_sha256) VALUES ($2, $1, $3)
         ON CONFLICT (connection_id) DO UPDATE SET token_sha256 = $3, token_created_at = now()
         WHERE agents.tenant_id = $1",
    )
    .bind(tenant)
    .bind(connection)
    .bind(&token_sha256[..])
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, connection: Uuid) -> Result<Option<AgentRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLUMNS} FROM agents WHERE tenant_id = $1 AND connection_id = $2")))
        .bind(tenant)
        .bind(connection)
        .fetch_optional(conn)
        .await
}

pub async fn list(conn: &mut PgConnection, tenant: Uuid, connections: &[Uuid]) -> Result<Vec<AgentRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLUMNS} FROM agents WHERE tenant_id = $1 AND connection_id = ANY($2)")))
        .bind(tenant)
        .bind(connections)
        .fetch_all(conn)
        .await
}

/// The relay's token check, before the tenant is known: (tenant, connection) of the
/// live agent connection enrolled with this token hash.
pub async fn authenticate(conn: &mut PgConnection, token_sha256: &[u8; 32]) -> Result<Option<(Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, connection_id FROM tessera_agent_authenticate($1)")
        .bind(&token_sha256[..])
        .fetch_optional(conn)
        .await
}

/// Agent connections whose health must change, across tenants: offline for longer
/// than `after_s` seconds and not yet flagged, or back online while flagged.
/// Returns (tenant, connection, online now).
pub async fn health_due(conn: &mut PgConnection, after_s: f64) -> Result<Vec<(Uuid, Uuid, bool)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, connection_id, online FROM tessera_agent_health_due(make_interval(secs => $1))")
        .bind(after_s)
        .fetch_all(conn)
        .await
}

/// What a relay reports about an agent session.
pub struct Presence<'a> {
    pub session: Uuid,
    pub online: bool,
    pub relay: &'a str,
    pub agent_version: &'a str,
    pub os: &'a str,
    pub roots: &'a Value,
}

/// Record a session's presence. Going offline only applies to the session that is
/// current, so a stale relay cannot mark a reconnected agent offline.
pub async fn record(conn: &mut PgConnection, tenant: Uuid, connection: Uuid, p: &Presence<'_>) -> Result<(), sqlx::Error> {
    if !p.online {
        return sqlx::query(
            "UPDATE agents SET online = false, last_seen = now()
             WHERE tenant_id = $1 AND connection_id = $2 AND session_id = $3",
        )
        .bind(tenant)
        .bind(connection)
        .bind(p.session)
        .execute(conn)
        .await
        .map(|_| ());
    }
    sqlx::query(
        "UPDATE agents SET online = true,
                connected_at = CASE WHEN session_id IS DISTINCT FROM $3 THEN now() ELSE connected_at END,
                session_id = $3, relay = $4, agent_version = $5, os = $6, roots = $7, last_seen = now()
         WHERE tenant_id = $1 AND connection_id = $2",
    )
    .bind(tenant)
    .bind(connection)
    .bind(p.session)
    .bind(p.relay)
    .bind(p.agent_version)
    .bind(p.os)
    .bind(Json(p.roots))
    .execute(conn)
    .await
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::TestDb;

    #[tokio::test]
    async fn tokens_authenticate_presence_and_isolation() {
        let Some(t) = TestDb::create().await else { return };
        let (a, b, conn_a) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
        for tenant in [a, b] {
            sqlx::query("INSERT INTO tenants (id, name, dek_wrapper, wrapped_dek) VALUES ($1, 't', 'local', '\\x00')")
                .bind(tenant)
                .execute(&t.owner)
                .await
                .unwrap();
        }
        sqlx::query(
            "INSERT INTO connections (id, tenant_id, name, provider, tier, root, options, state)
             VALUES ($1, $2, 'nas', 'agent', 'C', 'tessera', '{}', 'active')",
        )
        .bind(conn_a)
        .bind(a)
        .execute(&t.owner)
        .await
        .unwrap();
        let (h1, h2) = ([1u8; 32], [2u8; 32]);
        let mut tx = t.db.tenant_tx(a).await.unwrap();
        set_token(&mut tx, a, conn_a, &h1).await.unwrap();
        tx.commit().await.unwrap();

        let mut c = t.db.pool().acquire().await.unwrap();
        assert_eq!(authenticate(&mut c, &h1).await.unwrap(), Some((a, conn_a)));
        assert_eq!(authenticate(&mut c, &h2).await.unwrap(), None);

        // Rotation: the old hash stops working.
        let mut tx = t.db.tenant_tx(a).await.unwrap();
        set_token(&mut tx, a, conn_a, &h2).await.unwrap();
        let s1 = Uuid::now_v7();
        let roots = serde_json::json!([{"name": "media", "read_only": true}]);
        let p = |session, online| Presence { session, online, relay: "local", agent_version: "0.0.1", os: "linux", roots: &roots };
        record(&mut tx, a, conn_a, &p(s1, true)).await.unwrap();
        // A stale session cannot mark the agent offline; the current one can.
        record(&mut tx, a, conn_a, &p(Uuid::now_v7(), false)).await.unwrap();
        assert!(get(&mut tx, a, conn_a).await.unwrap().unwrap().online);
        record(&mut tx, a, conn_a, &p(s1, false)).await.unwrap();
        let row = get(&mut tx, a, conn_a).await.unwrap().unwrap();
        assert!(!row.online && row.last_seen.is_some() && row.agent_version.as_deref() == Some("0.0.1"));
        tx.commit().await.unwrap();
        assert_eq!(authenticate(&mut c, &h1).await.unwrap(), None);
        assert_eq!(authenticate(&mut c, &h2).await.unwrap(), Some((a, conn_a)));

        // Another tenant sees nothing; a deleted connection no longer authenticates.
        let mut tx = t.db.tenant_tx(b).await.unwrap();
        assert!(list(&mut tx, b, &[conn_a]).await.unwrap().is_empty());
        assert!(get(&mut tx, a, conn_a).await.unwrap().is_none(), "RLS hides other tenants' agents");
        tx.commit().await.unwrap();
        sqlx::query("UPDATE connections SET state = 'deleted', deleted_at = now() WHERE id = $1")
            .bind(conn_a)
            .execute(&t.owner)
            .await
            .unwrap();
        assert_eq!(authenticate(&mut c, &h2).await.unwrap(), None);
        drop(c);
        t.cleanup().await;
    }
}
