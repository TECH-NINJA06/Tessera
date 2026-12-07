//! Throwaway databases for integration tests.
//!
//! Each [`TestDb`] is a fresh database in the cluster at `TESSERA_TEST_ADMIN_URL`
//! (default: the local dev cluster, `postgres://postgres@127.0.0.1:55432/postgres`),
//! migrated by the owner role and opened as `tessera_app`, exactly like production.
//!
//! When no cluster is reachable, [`TestDb::create`] returns `None` and the test is
//! skipped with a message, unless `TESSERA_REQUIRE_DB=1` (CI), which makes it fail.

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection, PgConnection, PgPool};

use crate::bootstrap::{ensure_database, ensure_roles, migrate};
use crate::{APP_ROLE, Db};

pub const DEFAULT_ADMIN_URL: &str = "postgres://postgres@127.0.0.1:55432/postgres";
const OWNER: &str = "tessera";

pub struct TestDb {
    /// `tessera_app` pool: subject to row-level security.
    pub db: Db,
    /// Owner pool: migrations and admin-path operations (creating tenants).
    pub owner: PgPool,
    admin: PgConnectOptions,
    pub name: String,
}

impl TestDb {
    pub async fn create() -> Option<TestDb> {
        let url = std::env::var("TESSERA_TEST_ADMIN_URL")
            .unwrap_or_else(|_| DEFAULT_ADMIN_URL.to_string());
        let required = std::env::var("TESSERA_REQUIRE_DB").is_ok_and(|v| v == "1");
        let admin: PgConnectOptions = url.parse().expect("TESSERA_TEST_ADMIN_URL is not a URL");
        let mut conn = match PgConnection::connect_with(&admin).await {
            Ok(c) => c,
            Err(e) if !required => {
                eprintln!("SKIPPED: no Postgres at TESSERA_TEST_ADMIN_URL ({e})");
                return None;
            }
            Err(e) => panic!("TESSERA_REQUIRE_DB=1 but Postgres is unreachable: {e}"),
        };
        let name = format!("tessera_test_{}", tessera_core::ids::random_hex(6));
        ensure_roles(&mut conn, OWNER).await.expect("creating roles");
        ensure_database(&mut conn, &name, OWNER)
            .await
            .expect("creating test database");
        let _ = conn.close().await;

        let owner = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(admin.clone().username(OWNER).database(&name))
            .await
            .expect("connecting as owner");
        migrate(&owner).await.expect("migrating");
        let db = Db::connect_with(admin.clone().username(APP_ROLE).database(&name), 8)
            .await
            .expect("connecting as tessera_app");
        Some(TestDb {
            db,
            owner,
            admin,
            name,
        })
    }

    /// Drop the database. Call at the end of each test (a panicking test leaks its
    /// database; they are named `tessera_test_*`).
    pub async fn cleanup(self) {
        // `close` waits for checked-out connections; a test still holding one must
        // not hang here. DROP ... WITH (FORCE) disconnects stragglers anyway.
        let grace = std::time::Duration::from_secs(2);
        let _ = tokio::time::timeout(grace, self.db.pool().close()).await;
        let _ = tokio::time::timeout(grace, self.owner.close()).await;
        if let Ok(mut conn) = PgConnection::connect_with(&self.admin).await {
            let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.name
            )))
            .execute(&mut conn)
            .await;
        }
    }
}
