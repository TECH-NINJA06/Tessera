//! Where the shield reads from on a miss.
//!
//! - [`HttpOrigin`]: any HTTP server with Range support (load tests; D3 behind HTTP).
//! - [`ConnectorOrigin`]: a tenant's own storage through `tessera-connector`, with the
//!   credentials unsealed from D0 like a worker does. Request paths are
//!   `/t/<tenant>/<connection>/<object path>`, so cache keys carry the tenant.
//!   Tier B (drives) is never read this way: its renditions are pinned in D3 and
//!   served from `/d3/<tenant>/<asset>/<revision>/<path>` (spec: "shield reads Tier B
//!   from D3 only").

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tessera_connector::provider::{self, SealedConnection};
use tessera_connector::{Connection, ConnectorError};
use tessera_core::vault::KeyWrapper;
use tessera_db::{Db, connections, tenants};
use tokio::sync::OnceCell;
use uuid::Uuid;

#[derive(Debug, Clone, thiserror::Error)]
pub enum FetchError {
    #[error("origin says not found")]
    NotFound,
    #[error("range not satisfiable")]
    Unsatisfiable,
    #[error("origin budget exhausted")]
    BudgetExhausted,
    #[error("origin unavailable (circuit open)")]
    Unavailable,
    #[error("bad request path")]
    BadPath,
    #[error("origin error: {0}")]
    Origin(String),
}

impl FetchError {
    pub fn status(&self) -> u16 {
        match self {
            FetchError::NotFound | FetchError::BadPath => 404,
            FetchError::Unsatisfiable => 416,
            FetchError::BudgetExhausted | FetchError::Unavailable => 503,
            FetchError::Origin(_) => 502,
        }
    }
}

#[async_trait]
pub trait Origin: Send + Sync {
    /// Bytes `[start, start + len)` of `path` (fewer at the end) and the object size.
    async fn read(&self, path: &str, start: u64, len: u64, mutable: bool) -> Result<(Bytes, u64), FetchError>;
}

pub struct HttpOrigin {
    base: String,
    http: reqwest::Client,
}

impl HttpOrigin {
    pub fn new(base: &str) -> Self {
        HttpOrigin {
            base: base.trim_end_matches('/').to_string(),
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(256)
                .timeout(Duration::from_secs(30))
                .build()
                .expect("http client"),
        }
    }
}

#[async_trait]
impl Origin for HttpOrigin {
    async fn read(&self, path: &str, start: u64, len: u64, _mutable: bool) -> Result<(Bytes, u64), FetchError> {
        let end = start + len - 1;
        let resp = self
            .http
            .get(format!("{}{}", self.base, path))
            .header("Range", format!("bytes={start}-{end}"))
            .send()
            .await
            .map_err(|e| FetchError::Origin(e.to_string()))?;
        let status = resp.status().as_u16();
        match status {
            404 => return Err(FetchError::NotFound),
            416 => return Err(FetchError::Unsatisfiable),
            429 | 503 => return Err(FetchError::BudgetExhausted),
            s if !(200..300).contains(&s) => return Err(FetchError::Origin(format!("HTTP {s}"))),
            _ => {}
        }
        let total = resp
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit('/').next())
            .and_then(|n| n.parse::<u64>().ok());
        let mut data = resp.bytes().await.map_err(|e| FetchError::Origin(e.to_string()))?;
        let total = match total {
            Some(t) => t,
            None => {
                // 200: the origin ignored Range and sent everything.
                let t = data.len() as u64;
                let s = (start as usize).min(data.len());
                let e = ((end + 1) as usize).min(data.len());
                data = data.slice(s..e);
                t
            }
        };
        Ok((data, total))
    }
}

/// Reads tenants' storage through their D0 connections.
pub struct ConnectorOrigin {
    database_url: String,
    keys: KeyWrapper,
    db: OnceCell<Db>,
    conns: Mutex<HashMap<(Uuid, Uuid), Arc<Connection>>>,
    /// Sizes of immutable objects (one stat per object).
    sizes: Mutex<HashMap<String, u64>>,
    budget_wait: Duration,
    d3: Option<Arc<Connection>>,
}

impl ConnectorOrigin {
    /// Serve `/d3/...` paths from D3.
    pub fn with_d3(mut self, d3: tessera_connector::d3::D3) -> Self {
        self.d3 = Some(d3.conn);
        self
    }

    /// `/d3/<tenant>/<rest>` -> the D3 key `d3/<tenant>/<rest>`.
    pub fn parse_d3(path: &str) -> Option<String> {
        let rest = path.strip_prefix("/d3/")?;
        let (t, object) = rest.split_once('/')?;
        if object.is_empty() || object.contains("..") || object.starts_with('/') {
            return None;
        }
        Uuid::parse_str(t).ok()?;
        Some(format!("{}/{rest}", tessera_connector::d3::PREFIX))
    }

    /// The database pool is opened lazily on the serving runtime.
    pub fn new(database_url: &str, keys: KeyWrapper, budget_wait: Duration) -> Self {
        ConnectorOrigin {
            database_url: database_url.to_string(),
            keys,
            db: OnceCell::new(),
            conns: Mutex::new(HashMap::new()),
            sizes: Mutex::new(HashMap::new()),
            budget_wait,
            d3: None,
        }
    }

    /// `/t/<tenant>/<connection>/<object>` -> (tenant, connection, object)
    pub fn parse(path: &str) -> Option<(Uuid, Uuid, &str)> {
        let rest = path.strip_prefix("/t/")?;
        let (t, rest) = rest.split_once('/')?;
        let (c, object) = rest.split_once('/')?;
        if object.is_empty() || object.contains("..") {
            return None;
        }
        Some((Uuid::parse_str(t).ok()?, Uuid::parse_str(c).ok()?, object))
    }

    async fn connection(&self, tenant: Uuid, id: Uuid) -> Result<Arc<Connection>, FetchError> {
        if let Some(c) = self.conns.lock().unwrap().get(&(tenant, id)) {
            return Ok(c.clone());
        }
        let db = self
            .db
            .get_or_try_init(|| Db::connect(&self.database_url, 8))
            .await
            .map_err(|e| FetchError::Origin(format!("database: {e}")))?;
        let err = |e: tessera_db::sqlx::Error| FetchError::Origin(format!("database: {e}"));
        let mut tx = db.tenant_read_tx(tenant).await.map_err(err)?;
        let row = connections::get(&mut tx, tenant, id).await.map_err(err)?.ok_or(FetchError::NotFound)?;
        if tessera_core::model::read_once(&row.provider, &row.tier) {
            // Drives and agents are ingest sources, never delivery origins (D3 is).
            return Err(FetchError::BadPath);
        }
        let t = tenants::get(&mut tx, tenant).await.map_err(err)?.ok_or(FetchError::NotFound)?;
        tx.commit().await.map_err(err)?;
        let dek = self
            .keys
            .unwrap(&t.dek_wrapper, tenant, &t.wrapped_dek)
            .await
            .map_err(|e| FetchError::Origin(format!("vault: {e}")))?;
        let (mut conn, _) = provider::open_sealed(
            &SealedConnection {
                id: row.id,
                tenant_id: tenant,
                provider: &row.provider,
                options: &row.options.0,
                credentials: row.credentials.as_deref(),
                capabilities: row.capabilities.as_ref().map(|c| &c.0),
            },
            &dek,
            false,
        )
        .map_err(|e| FetchError::Origin(format!("connection: {e}")))?;
        conn.max_budget_wait = self.budget_wait;
        let conn = Arc::new(conn);
        self.conns.lock().unwrap().insert((tenant, id), conn.clone());
        Ok(conn)
    }
}

fn map_err(e: ConnectorError) -> FetchError {
    match e {
        ConnectorError::NotFound(_) => FetchError::NotFound,
        ConnectorError::QuotaExhausted(_) | ConnectorError::Throttled(_) => FetchError::BudgetExhausted,
        other => FetchError::Origin(other.type_code().to_string()),
    }
}

#[async_trait]
impl Origin for ConnectorOrigin {
    async fn read(&self, path: &str, start: u64, len: u64, mutable: bool) -> Result<(Bytes, u64), FetchError> {
        let (conn, object) = match (Self::parse_d3(path), &self.d3) {
            (Some(key), Some(d3)) => (d3.clone(), key),
            (Some(_), None) => return Err(FetchError::NotFound),
            (None, _) => {
                let (tenant, conn_id, object) = Self::parse(path).ok_or(FetchError::BadPath)?;
                (self.connection(tenant, conn_id).await?, object.to_string())
            }
        };
        let object = object.as_str();
        let known = if mutable { None } else { self.sizes.lock().unwrap().get(path).copied() };
        let size = match known {
            Some(s) => s,
            None => {
                let s = conn.stat(object).await.map_err(map_err)?.content_length();
                if !mutable {
                    self.sizes.lock().unwrap().insert(path.to_string(), s);
                }
                s
            }
        };
        if start >= size {
            return Err(FetchError::Unsatisfiable);
        }
        let n = len.min(size - start);
        let data = conn.read_range(object, start, n).await.map_err(map_err)?;
        Ok((data, size))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connector_paths() {
        let (t, c) = (Uuid::now_v7(), Uuid::now_v7());
        let p = format!("/t/{t}/{c}/tessera/a/r/cmaf/720p/seg_00001.m4s");
        assert_eq!(ConnectorOrigin::parse(&p), Some((t, c, "tessera/a/r/cmaf/720p/seg_00001.m4s")));
        assert_eq!(ConnectorOrigin::parse(&format!("/t/{t}/{c}/")), None);
        assert_eq!(ConnectorOrigin::parse(&format!("/t/{t}/{c}/a/../../x")), None);
        assert_eq!(ConnectorOrigin::parse("/t/x/y/z"), None);
        assert_eq!(ConnectorOrigin::parse_d3(&format!("/d3/{t}/a/r/cmaf/720p/chunk_00001.mp4")), Some(format!("d3/{t}/a/r/cmaf/720p/chunk_00001.mp4")));
        assert_eq!(ConnectorOrigin::parse_d3(&format!("/d3/{t}/a/../../x")), None);
        assert_eq!(ConnectorOrigin::parse_d3("/d3/not-a-uuid/a"), None);
    }

    #[tokio::test]
    async fn d3_paths_read_from_d3() {
        let dir = tempfile::tempdir().unwrap();
        let t = Uuid::now_v7();
        let file = dir.path().join(format!("d3/{t}/a/r/cmaf/720p/chunk_00001.mp4"));
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"0123456789").unwrap();
        let o = ConnectorOrigin::new("postgres://unused", KeyWrapper::Local(tessera_core::vault::MasterKey::from_base64(&tessera_core::vault::MasterKey::generate_base64()).unwrap()), Duration::from_secs(1))
            .with_d3(tessera_connector::d3::D3::fs(dir.path()).unwrap());
        let (b, total) = o.read(&format!("/d3/{t}/a/r/cmaf/720p/chunk_00001.mp4"), 2, 4, false).await.unwrap();
        assert_eq!((&b[..], total), (&b"2345"[..], 10));
    }
}
