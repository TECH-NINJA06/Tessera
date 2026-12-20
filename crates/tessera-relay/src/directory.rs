//! Who an agent is: token checks and presence records. D0 in production
//! ([`DbDirectory`]); [`MemoryDirectory`] for tests and local development.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use serde_json::Value;
use uuid::Uuid;

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The connection an enrollment token belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Identity {
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
}

/// A session's presence, as the relay reports it.
#[derive(Debug, Clone)]
pub struct Presence {
    pub session: Uuid,
    pub online: bool,
    pub relay: String,
    pub agent_version: String,
    pub os: String,
    pub roots: Value,
}

pub trait Directory: Send + Sync + 'static {
    /// The identity enrolled with this token hash (SHA-256 of the token), if any.
    fn authenticate(&self, token_sha256: [u8; 32]) -> BoxFut<'_, anyhow::Result<Option<Identity>>>;
    fn record(&self, who: Identity, presence: Presence) -> BoxFut<'_, anyhow::Result<()>>;
}

/// D0: `tessera_agent_authenticate` (SECURITY DEFINER) and the tenant's `agents` row.
pub struct DbDirectory {
    pub db: tessera_db::Db,
}

impl Directory for DbDirectory {
    fn authenticate(&self, token_sha256: [u8; 32]) -> BoxFut<'_, anyhow::Result<Option<Identity>>> {
        Box::pin(async move {
            let mut c = self.db.pool().acquire().await?;
            let found = tessera_db::agents::authenticate(&mut c, &token_sha256).await?;
            Ok(found.map(|(tenant_id, connection_id)| Identity { tenant_id, connection_id }))
        })
    }

    fn record(&self, who: Identity, p: Presence) -> BoxFut<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let mut tx = self.db.tenant_tx(who.tenant_id).await?;
            tessera_db::agents::record(
                &mut tx,
                who.tenant_id,
                who.connection_id,
                &tessera_db::agents::Presence {
                    session: p.session,
                    online: p.online,
                    relay: &p.relay,
                    agent_version: &p.agent_version,
                    os: &p.os,
                    roots: &p.roots,
                },
            )
            .await?;
            tx.commit().await?;
            Ok(())
        })
    }
}

/// Tokens and presence in memory.
#[derive(Default)]
pub struct MemoryDirectory {
    tokens: Mutex<HashMap<[u8; 32], Identity>>,
    /// Every presence record, in order: (connection, online).
    pub presence: Mutex<Vec<(Uuid, bool)>>,
}

impl MemoryDirectory {
    pub fn enroll(&self, token: &str, who: Identity) {
        self.tokens.lock().unwrap().insert(tessera_core::ids::agent_token_sha256(token), who);
    }

    pub fn revoke(&self, token: &str) {
        self.tokens.lock().unwrap().remove(&tessera_core::ids::agent_token_sha256(token));
    }
}

impl Directory for MemoryDirectory {
    fn authenticate(&self, token_sha256: [u8; 32]) -> BoxFut<'_, anyhow::Result<Option<Identity>>> {
        let found = self.tokens.lock().unwrap().get(&token_sha256).copied();
        Box::pin(async move { Ok(found) })
    }

    fn record(&self, who: Identity, p: Presence) -> BoxFut<'_, anyhow::Result<()>> {
        self.presence.lock().unwrap().push((who.connection_id, p.online));
        Box::pin(async { Ok(()) })
    }
}
