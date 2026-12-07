//! Database bootstrap for development and single-node installs: roles, database,
//! migrations. Managed deployments create the roles with infrastructure code
//! (Terraform) and run only [`migrate`].
//!
//! Roles are created without passwords: this is meant for a local cluster with
//! `trust` authentication on 127.0.0.1. Elsewhere, set passwords out of band.

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection, PgConnection, PgPool};

use crate::{APP_ROLE, MIGRATOR};

#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    #[error("invalid identifier {0:?}: use lowercase letters, digits and _")]
    BadIdentifier(String),
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

fn ident(s: &str) -> Result<&str, BootstrapError> {
    let ok = !s.is_empty()
        && s.len() <= 63
        && s.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if ok {
        Ok(s)
    } else {
        Err(BootstrapError::BadIdentifier(s.to_string()))
    }
}

/// Create the owner and app roles if they do not exist. Serialized with an advisory
/// lock: concurrent test processes call this too.
pub async fn ensure_roles(admin: &mut PgConnection, owner: &str) -> Result<(), BootstrapError> {
    let owner = ident(owner)?;
    let mut tx = admin.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(7355608)")
        .execute(&mut *tx)
        .await?;
    for role in [owner, APP_ROLE] {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                .bind(role)
                .fetch_one(&mut *tx)
                .await?;
        if !exists {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
            )))
            .execute(&mut *tx)
            .await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

/// Create `database` owned by `owner` if it does not exist.
pub async fn ensure_database(
    admin: &mut PgConnection,
    database: &str,
    owner: &str,
) -> Result<bool, BootstrapError> {
    let (database, owner) = (ident(database)?, ident(owner)?);
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(database)
            .fetch_one(&mut *admin)
            .await?;
    if !exists {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE {database} OWNER {owner} ENCODING 'UTF8' TEMPLATE template0"
        )))
        .execute(&mut *admin)
        .await?;
    }
    Ok(!exists)
}

/// Apply pending migrations. Connect as the owner role.
pub async fn migrate(owner_pool: &PgPool) -> Result<(), BootstrapError> {
    MIGRATOR.run(owner_pool).await?;
    Ok(())
}

/// Revert migrations down to (not including) `target` version; 0 reverts all.
pub async fn undo(owner_pool: &PgPool, target: i64) -> Result<(), BootstrapError> {
    MIGRATOR.undo(owner_pool, target).await?;
    Ok(())
}

/// Roles, database and migrations in one step. `admin` must be a superuser (or a
/// role with CREATEROLE and CREATEDB) connection options for any database.
pub async fn bootstrap(
    admin: &PgConnectOptions,
    database: &str,
    owner: &str,
) -> Result<PgPool, BootstrapError> {
    let mut conn = PgConnection::connect_with(admin).await?;
    ensure_roles(&mut conn, owner).await?;
    ensure_database(&mut conn, database, owner).await?;
    conn.close().await?;
    let owner_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(admin.clone().username(owner).database(database))
        .await?;
    migrate(&owner_pool).await?;
    Ok(owner_pool)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_validated() {
        assert!(ident("tessera").is_ok());
        assert!(ident("tessera_test_01ab").is_ok());
        for bad in ["", "Tessera", "1abc", "a-b", "a;drop", "x y"] {
            assert!(ident(bad).is_err(), "{bad}");
        }
    }
}
